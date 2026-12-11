import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createDelivery, createEnvelope } from '@relaybus/testing';
import { ConfigurationError, type ClaimedDelivery, type EventEnvelope } from '@relaybus/core';
import { createPostgresMoveSql, PostgresEventStore } from '../src/index.js';
import { startDatabase, uniqueSchema, type TestDatabase } from './support/postgres-container.js';

let database: TestDatabase;

beforeAll(async () => {
  database = await startDatabase();
});

afterAll(async () => {
  await database.stop();
});

function store(schema: string, laneScope?: string): PostgresEventStore {
  return new PostgresEventStore({
    pool: database.pool,
    schema,
    wakeUp: 'poll',
    ...(laneScope === undefined ? {} : { laneScope }),
  });
}

async function publish(
  target: PostgresEventStore,
  event: EventEnvelope,
  handlers: readonly string[],
): Promise<void> {
  await target.transaction((transaction) =>
    target.append(
      transaction,
      [{ event, deliveries: handlers.map((handler) => createDelivery(handler)) }],
      new Date(),
    ),
  );
}

async function claim(
  target: PostgresEventStore,
  handlers: readonly string[],
  owner: string,
): Promise<ClaimedDelivery[]> {
  const now = new Date();
  return target.claim({
    handlers,
    limit: 50,
    leaseOwner: owner,
    leaseExpiresAt: new Date(now.getTime() + 60_000),
    now,
  });
}

/** Claims and completes until nothing is left; returns `handler:eventId` in the order they ran. */
async function drain(
  target: PostgresEventStore,
  handlers: readonly string[],
  owner: string,
): Promise<string[]> {
  const ran: string[] = [];
  for (let round = 0; round < 50; round += 1) {
    const claimed = await claim(target, handlers, owner);
    if (claimed.length === 0) {
      return ran;
    }
    for (const delivery of claimed) {
      expect(await target.complete(delivery, new Date())).toBe(true);
      ran.push(`${delivery.handler}:${delivery.event.id}`);
    }
  }
  throw new Error('deliveries never ran out');
}

interface MoveCounts {
  readonly removed_deliveries: number;
  readonly moved_deliveries: number;
  readonly moved_events: number;
  readonly moved_key_sequences: number;
}

async function move(shared: string, own: string, handlers: readonly string[]): Promise<MoveCounts> {
  const sql = createPostgresMoveSql({ from: { schema: shared }, to: { schema: own }, handlers });
  const results = (await database.pool.query(sql)) as unknown as { rows: MoveCounts[] }[];
  return results.at(-1)!.rows[0]!;
}

async function count(schema: string, table: string): Promise<number> {
  const { rows } = await database.pool.query<{ total: number }>(
    `SELECT count(*)::int AS total FROM "${schema}".relaybus_${table}`,
  );
  return rows[0]!.total;
}

describe('moving a service out of shared tables', () => {
  it('moves the pending deliveries of the handlers and leaves every other service its own', async () => {
    const shared = uniqueSchema();
    const own = uniqueSchema();
    const sharedStore = store(shared);
    const ownStore = store(own);
    await sharedStore.setup();
    await ownStore.setup();
    const first = createEnvelope({ key: 'reservation-1' });
    const second = createEnvelope({ key: 'reservation-1' });
    const unkeyed = createEnvelope();
    const both = createEnvelope({ key: 'order-9' });
    await publish(sharedStore, first, ['reservations.reminder']);
    await publish(sharedStore, second, ['reservations.reminder']);
    await publish(sharedStore, unkeyed, ["reservations.it's-quoted"]);
    await publish(sharedStore, both, ['reservations.reminder', 'billing.invoice']);

    const counts = await move(shared, own, ['reservations.reminder', "reservations.it's-quoted"]);

    expect(counts).toEqual({
      removed_deliveries: 4,
      moved_deliveries: 4,
      moved_events: 4,
      moved_key_sequences: 2,
    });
    expect(
      await drain(ownStore, ['reservations.reminder', "reservations.it's-quoted"], 'new'),
    ).toEqual(
      expect.arrayContaining([
        `reservations.reminder:${first.id}`,
        `reservations.reminder:${second.id}`,
        `reservations.it's-quoted:${unkeyed.id}`,
        `reservations.reminder:${both.id}`,
      ]),
    );
    expect(await drain(sharedStore, ['reservations.reminder'], 'old')).toEqual([]);
    expect(await drain(sharedStore, ['billing.invoice'], 'billing')).toEqual([
      `billing.invoice:${both.id}`,
    ]);
  });

  it('keeps the order of a key and continues its sequence in the new tables', async () => {
    const shared = uniqueSchema();
    const own = uniqueSchema();
    const sharedStore = store(shared);
    const ownStore = store(own);
    await sharedStore.setup();
    await ownStore.setup();
    const events = [1, 2, 3].map(() => createEnvelope({ key: 'reservation-7' }));
    for (const event of events) {
      await publish(sharedStore, event, ['reservations.reminder']);
    }

    await move(shared, own, ['reservations.reminder']);
    const later = createEnvelope({ key: 'reservation-7' });
    await publish(ownStore, later, ['reservations.reminder']);

    const ran: string[] = [];
    for (let round = 0; round < 10; round += 1) {
      const claimed = await claim(ownStore, ['reservations.reminder'], 'new');
      expect(claimed.length).toBeLessThanOrEqual(1);
      if (claimed.length === 0) {
        break;
      }
      await ownStore.complete(claimed[0]!, new Date());
      ran.push(claimed[0]!.event.id);
    }
    expect(ran).toEqual([...events, later].map((event) => event.id));
  });

  it('leaves a delivery a live lease holds in flight, and a second run moves it once it is free again', async () => {
    const shared = uniqueSchema();
    const own = uniqueSchema();
    const sharedStore = store(shared);
    const ownStore = store(own);
    await sharedStore.setup();
    await ownStore.setup();
    const running = createEnvelope({ key: 'reservation-3' });
    await publish(sharedStore, running, ['reservations.reminder']);
    const [held] = await claim(sharedStore, ['reservations.reminder'], 'old-pod');

    expect((await move(shared, own, ['reservations.reminder'])).moved_deliveries).toBe(0);

    await sharedStore.release(held!, new Date());
    expect((await move(shared, own, ['reservations.reminder'])).moved_deliveries).toBe(1);
    expect((await move(shared, own, ['reservations.reminder'])).moved_deliveries).toBe(0);
    expect(await drain(ownStore, ['reservations.reminder'], 'new')).toEqual([
      `reservations.reminder:${running.id}`,
    ]);
  });

  it('moves dead deliveries as dead, so they can be requeued from the new tables', async () => {
    const shared = uniqueSchema();
    const own = uniqueSchema();
    const sharedStore = store(shared);
    const ownStore = store(own);
    await sharedStore.setup();
    await ownStore.setup();
    await publish(sharedStore, createEnvelope(), ['reservations.reminder']);
    const [failing] = await claim(sharedStore, ['reservations.reminder'], 'old-pod');
    await sharedStore.bury(failing!, { name: 'Error', message: 'gave up' }, new Date());

    expect((await move(shared, own, ['reservations.reminder'])).moved_deliveries).toBe(1);

    expect(await count(shared, 'deliveries')).toBe(0);
    const { rows } = await database.pool.query<{ id: string; status: string }>(
      `SELECT id, status FROM "${own}".relaybus_deliveries`,
    );
    expect(rows.map((row) => row.status)).toEqual(['dead']);
    expect(await ownStore.requeue([rows[0]!.id], new Date())).toBe(1);
    expect(await drain(ownStore, ['reservations.reminder'], 'new')).toHaveLength(1);
  });

  it('moves out of lanes of a scope into the default lanes of the new tables', async () => {
    const shared = uniqueSchema();
    const own = uniqueSchema();
    const scoped = store(shared, 'reservations');
    const ownStore = store(own);
    await scoped.setup();
    await ownStore.setup();
    const event = createEnvelope({ key: 'reservation-5' });
    await publish(scoped, event, ['reservations.reminder']);

    await move(shared, own, ['reservations.reminder']);

    const { rows } = await database.pool.query<{ lane: number }>(
      `SELECT lane FROM "${own}".relaybus_deliveries`,
    );
    expect(rows[0]!.lane).toBeLessThan(256);
    expect(await drain(ownStore, ['reservations.reminder'], 'new')).toEqual([
      `reservations.reminder:${event.id}`,
    ]);
  });

  it('deletes a duplicate the new tables already have instead of failing on it', async () => {
    const shared = uniqueSchema();
    const own = uniqueSchema();
    const sharedStore = store(shared);
    const ownStore = store(own);
    await sharedStore.setup();
    await ownStore.setup();
    const event = createEnvelope({ key: 'reservation-2' });
    await publish(sharedStore, event, ['reservations.reminder']);
    await publish(ownStore, event, ['reservations.reminder']);

    expect(await move(shared, own, ['reservations.reminder'])).toMatchObject({
      removed_deliveries: 1,
      moved_deliveries: 0,
    });
    expect(await drain(ownStore, ['reservations.reminder'], 'new')).toEqual([
      `reservations.reminder:${event.id}`,
    ]);
    expect(await count(shared, 'deliveries')).toBe(0);
  });

  it('merges the handlers of an event moved in two runs, so a republish runs neither again', async () => {
    const shared = uniqueSchema();
    const own = uniqueSchema();
    const sharedStore = store(shared);
    const ownStore = store(own);
    await sharedStore.setup();
    await ownStore.setup();
    const event = createEnvelope();
    await publish(sharedStore, event, ['reservations.a', 'reservations.b']);
    const [held] = await claim(sharedStore, ['reservations.b'], 'old-pod');

    expect((await move(shared, own, ['reservations.a', 'reservations.b'])).moved_deliveries).toBe(
      1,
    );
    await sharedStore.release(held!, new Date());
    expect((await move(shared, own, ['reservations.a', 'reservations.b'])).moved_deliveries).toBe(
      1,
    );

    const { rows } = await database.pool.query<{ handlers: string[] }>(
      `SELECT handlers FROM "${own}".relaybus_events WHERE id = $1`,
      [event.id],
    );
    expect(rows[0]!.handlers).toEqual(['reservations.a', 'reservations.b']);
    expect(await drain(ownStore, ['reservations.a', 'reservations.b'], 'new')).toHaveLength(2);
    await publish(ownStore, event, ['reservations.a', 'reservations.b']);
    expect(await drain(ownStore, ['reservations.a', 'reservations.b'], 'new')).toEqual([]);
  });

  it('waits for a claim that holds a lane of the shared tables before it picks anything', async () => {
    const shared = uniqueSchema();
    const own = uniqueSchema();
    const sharedStore = store(shared);
    await sharedStore.setup();
    await store(own).setup();
    await publish(sharedStore, createEnvelope(), ['reservations.reminder']);
    const claimer = await database.pool.connect();
    try {
      await claimer.query('BEGIN');
      await claimer.query(
        `SELECT lane FROM "${shared}".relaybus_lanes WHERE lane = 0 FOR NO KEY UPDATE`,
      );
      let settled = false;
      const moving = move(shared, own, ['reservations.reminder']).finally(() => {
        settled = true;
      });
      await new Promise((resolve) => setTimeout(resolve, 300));
      expect(settled).toBe(false);
      await claimer.query('COMMIT');
      expect((await moving).moved_deliveries).toBe(1);
    } finally {
      claimer.release();
    }
  });

  it('leaves the followers of a key whose head a live lease holds, and moves them in order later', async () => {
    const shared = uniqueSchema();
    const own = uniqueSchema();
    const sharedStore = store(shared);
    const ownStore = store(own);
    await sharedStore.setup();
    await ownStore.setup();
    const head = createEnvelope({ key: 'reservation-4' });
    const follower = createEnvelope({ key: 'reservation-4' });
    await publish(sharedStore, head, ['reservations.reminder']);
    await publish(sharedStore, follower, ['reservations.reminder']);
    const [held] = await claim(sharedStore, ['reservations.reminder'], 'old-pod');
    expect(held!.event.id).toBe(head.id);

    expect((await move(shared, own, ['reservations.reminder'])).moved_deliveries).toBe(0);
    await sharedStore.release(held!, new Date());
    expect((await move(shared, own, ['reservations.reminder'])).moved_deliveries).toBe(2);

    const first = await claim(ownStore, ['reservations.reminder'], 'new');
    expect(first.map((delivery) => delivery.event.id)).toEqual([head.id]);
  });

  it('counts the attempt of a delivery whose lease expired in flight', async () => {
    const shared = uniqueSchema();
    const own = uniqueSchema();
    const sharedStore = store(shared);
    await sharedStore.setup();
    await store(own).setup();
    await publish(sharedStore, createEnvelope(), ['reservations.reminder']);
    expect(await claim(sharedStore, ['reservations.reminder'], 'crashed-pod')).toHaveLength(1);
    await database.pool.query(
      `UPDATE "${shared}".relaybus_lanes SET lease_expires_at = now() - interval '1 second' WHERE lease_owner = 'crashed-pod'`,
    );

    expect((await move(shared, own, ['reservations.reminder'])).moved_deliveries).toBe(1);

    const { rows } = await database.pool.query<{ attempts: number }>(
      `SELECT attempts FROM "${own}".relaybus_deliveries`,
    );
    expect(rows.map((row) => row.attempts)).toEqual([1]);
  });

  it('lists a handler that already completed on the moved event and keeps its completion time, so a republish does not run it again', async () => {
    const shared = uniqueSchema();
    const own = uniqueSchema();
    const sharedStore = store(shared);
    const ownStore = store(own);
    await sharedStore.setup();
    await ownStore.setup();
    const event = createEnvelope();
    await publish(sharedStore, event, ['reservations.a', 'reservations.b']);
    expect(await drain(sharedStore, ['reservations.a'], 'old-pod')).toHaveLength(1);

    expect((await move(shared, own, ['reservations.a', 'reservations.b'])).moved_deliveries).toBe(
      1,
    );

    const completedAt = `SELECT event_id, completed_at FROM "%s".relaybus_event_completions`;
    const { rows: sharedCompletions } = await database.pool.query(
      completedAt.replace('%s', shared),
    );
    const { rows: ownCompletions } = await database.pool.query(completedAt.replace('%s', own));
    expect(sharedCompletions).toHaveLength(1);
    expect(ownCompletions).toEqual(sharedCompletions);
    expect(await drain(ownStore, ['reservations.a', 'reservations.b'], 'new')).toEqual([
      `reservations.b:${event.id}`,
    ]);
    await publish(ownStore, event, ['reservations.a', 'reservations.b']);
    expect(await drain(ownStore, ['reservations.a', 'reservations.b'], 'new')).toEqual([]);
  });

  it('rolls back when a different delivery in the new tables has the same id', async () => {
    const shared = uniqueSchema();
    const own = uniqueSchema();
    const sharedStore = store(shared);
    const ownStore = store(own);
    await sharedStore.setup();
    await ownStore.setup();
    await publish(sharedStore, createEnvelope(), ['reservations.reminder']);
    await publish(ownStore, createEnvelope(), ['reservations.other']);
    await database.pool.query(
      `UPDATE "${own}".relaybus_deliveries SET id = (SELECT id FROM "${shared}".relaybus_deliveries)`,
    );

    await expect(move(shared, own, ['reservations.reminder'])).rejects.toThrow(/duplicate key/);
    expect(await count(shared, 'deliveries')).toBe(1);
  });

  it('rejects the same tables, a scoped destination and no handlers', () => {
    expect(() =>
      createPostgresMoveSql({ from: { schema: 'a' }, to: { schema: 'a' }, handlers: ['h'] }),
    ).toThrow(ConfigurationError);
    expect(() =>
      createPostgresMoveSql({
        from: { schema: 'a' },
        to: { schema: 'b', laneScope: 'x' },
        handlers: ['h'],
      }),
    ).toThrow(ConfigurationError);
    expect(() =>
      createPostgresMoveSql({ from: { schema: 'a' }, to: { schema: 'b' }, handlers: [] }),
    ).toThrow(ConfigurationError);
    expect(() =>
      createPostgresMoveSql({ from: { schema: 'a' }, to: { schema: 'b' }, handlers: ['a\0b'] }),
    ).toThrow(ConfigurationError);
  });
});
