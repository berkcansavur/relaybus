import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createDelivery, createEnvelope } from '@relaybus/testing';
import { type ClaimedDelivery } from '@relaybus/core';
import { PostgresEventStore } from '../src/index.js';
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

/** Publishes one event for `handler` and buries its delivery: a dead letter of the store. */
async function deadLetter(target: PostgresEventStore, handler: string): Promise<ClaimedDelivery> {
  await target.transaction((transaction) =>
    target.append(
      transaction,
      [{ event: createEnvelope({ key: handler }), deliveries: [createDelivery(handler)] }],
      new Date(),
    ),
  );
  const now = new Date();
  const [claimed] = await target.claim({
    handlers: [handler],
    limit: 1,
    leaseOwner: `worker-${handler}`,
    leaseExpiresAt: new Date(now.getTime() + 60_000),
    now,
  });
  expect(await target.bury(claimed!, { name: 'Error', message: 'x' }, now)).toBe(true);
  return claimed!;
}

describe('maintenance of stores of different lane scopes sharing the tables', () => {
  it('counts, lists, requeues and purges only the deliveries of its own scope', async () => {
    const schema = uniqueSchema();
    const reservations = store(schema, 'reservations');
    await reservations.setup();
    const analytics = store(schema, 'analytics');
    const unscoped = store(schema);
    const reservationDead = await deadLetter(reservations, 'reservations.reminder');
    const analyticsDead = await deadLetter(analytics, 'analytics.report');
    const unscopedDead = await deadLetter(unscoped, 'legacy.handler');

    for (const [target, handler] of [
      [reservations, 'reservations.reminder'],
      [analytics, 'analytics.report'],
      [unscoped, 'legacy.handler'],
    ] as const) {
      expect(await target.statistics(new Date())).toMatchObject({ pending: 0, dead: 1 });
      const listed = await target.listDeliveries({});
      expect(listed.map((delivery) => delivery.handler)).toEqual([handler]);
    }

    // Another scope's dead letter is not requeued, even by id.
    expect(await reservations.requeue([analyticsDead.deliveryId], new Date())).toBe(0);
    expect(await unscoped.requeue([reservationDead.deliveryId], new Date())).toBe(0);
    expect(await reservations.requeue([unscopedDead.deliveryId], new Date())).toBe(0);

    // A purge with retention removes only the store's own dead letters.
    const later = new Date(Date.now() + 60_000);
    expect(await reservations.purge({ deadBefore: later, completedBefore: later })).toMatchObject({
      deletedDeliveries: 1,
    });
    expect(await reservations.statistics(new Date())).toMatchObject({ dead: 0 });
    expect(await analytics.statistics(new Date())).toMatchObject({ dead: 1 });
    expect(await unscoped.statistics(new Date())).toMatchObject({ dead: 1 });
    expect(await analytics.requeue([analyticsDead.deliveryId], new Date())).toBe(1);
    expect(await analytics.statistics(new Date())).toMatchObject({ pending: 1, dead: 0 });
  });
});
