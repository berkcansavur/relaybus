import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { at, createDelivery, createEnvelope } from '@relaybus/testing';
import { PostgresEventStore } from '../src/index.js';
import { claimWithLease } from './support/claim.js';
import { startDatabase, uniqueSchema, type TestDatabase } from './support/postgres-container.js';

let database: TestDatabase;
beforeAll(async () => {
  database = await startDatabase();
});
afterAll(async () => {
  await database.stop();
});

async function claimedDelivery() {
  const store = new PostgresEventStore({ pool: database.pool, schema: uniqueSchema() });
  await store.setup();
  await store.transaction((transaction) =>
    store.append(
      transaction,
      [{ event: createEnvelope(), deliveries: [createDelivery('h')] }],
      at(0),
    ),
  );
  const [claimed] = await claimWithLease(store, {
    handlers: ['h'],
    limit: 10,
    owner: 'w',
    now: at(0),
  });
  return { store, claimed: claimed! };
}

describe('handler error text', () => {
  it('reschedules a delivery whose error message contains a NUL, storing U+FFFD in its place', async () => {
    const { store, claimed } = await claimedDelivery();

    const error = { name: 'Error', message: 'bad input: a\u0000b', stack: 'at \u0000' };
    expect(await store.reschedule(claimed, at(1000), error, at(1))).toBe(true);

    const [delivery] = await store.listDeliveries({});
    expect(delivery!.lastError).toEqual({
      name: 'Error',
      message: 'bad input: a�b',
      stack: 'at �',
    });
  });

  it('buries a delivery whose error message contains lone surrogates and keeps surrogate pairs', async () => {
    const { store, claimed } = await claimedDelivery();

    const error = { name: 'Error', message: 'x\ud800y\udc00z 😀', code: 'E' };
    expect(await store.bury(claimed, error, at(1))).toBe(true);

    const [delivery] = await store.listDeliveries({ status: 'dead' });
    expect(delivery!.lastError).toEqual({ name: 'Error', message: 'x�y�z 😀', code: 'E' });
  });

  it('stores an error message without such characters unchanged', async () => {
    const { store, claimed } = await claimedDelivery();

    const error = { name: 'TypeError', message: 'tab\there "quoted" \\u0000 literal' };
    expect(await store.bury(claimed, error, at(1))).toBe(true);

    const [delivery] = await store.listDeliveries({ status: 'dead' });
    expect(delivery!.lastError).toEqual(error);
  });
});
