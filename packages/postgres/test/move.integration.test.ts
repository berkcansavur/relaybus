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
  readonly moved_deliveries: number;
  readonly moved_events: number;
  readonly moved_key_sequences: number;
  readonly removed_events: number;
}

async function move(shared: string, own: string, handlers: readonly string[]): Promise<MoveCounts> {
  const sql = createPostgresMoveSql({ from: { schema: shared }, to: { schema: own }, handlers });
  const { rows } = await database.pool.query<MoveCounts>(sql);
  return rows[0]!;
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
      moved_deliveries: 4,
      moved_events: 4,
      moved_key_sequences: 2,
      removed_events: 3,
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
