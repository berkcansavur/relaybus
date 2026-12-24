import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import {
  EventValidationError,
  NonRetryableError,
  RelayBus,
  defineEvent,
  type EventEnvelope,
} from '@relaybus/core';
import { createEnvelope } from '@relaybus/testing';
import { PostgresEventStore } from '../src/index.js';
import { startDatabase, uniqueSchema, type TestDatabase } from './support/postgres-container.js';

class Parsed extends defineEvent<{ text: string }>('parsed.v1') {}

const NUL = 'before\u0000after';
const LONE_SURROGATE = 'broken \ud83d emoji';

let database: TestDatabase;

beforeAll(async () => {
  database = await startDatabase();
});

afterAll(async () => {
  await database.stop();
});

async function createBus(handle: () => void, attempts = 1): Promise<RelayBus> {
  const bus = new RelayBus({
    store: new PostgresEventStore({
      pool: database.pool,
      schema: uniqueSchema(),
      wakeUp: 'poll',
    }),
    retry: { attempts, initialDelay: '1h', jitter: 'none' },
    logger: { log: () => undefined, warn: () => undefined, error: () => undefined },
  });
  bus.subscribe(Parsed, async () => handle(), { id: 'handler' });
  await bus.store.setup!();
  return bus;
}

describe('text PostgreSQL cannot store', () => {
  it.each([
    ['NUL', NUL, 'before\ufffdafter'],
    ['a lone surrogate', LONE_SURROGATE, 'broken \ufffd emoji'],
  ])('records a failure whose message contains %s', async (_name, message, stored) => {
    for (const { attempts, status } of [
      { attempts: 1, status: 'dead' },
      { attempts: 2, status: 'pending' },
    ] as const) {
      const bus = await createBus(() => {
        throw new Error(message);
      }, attempts);
      await bus.transaction(() => bus.publish(new Parsed({ text: 'ok' })));
      await bus.runOnce();
      const [delivery] = await bus.listDeliveries();
      expect(delivery).toMatchObject({ status, attempts: 1, lastError: { message: stored } });
    }
  });

  it.each<[string, Partial<EventEnvelope>, string]>([
    ['NUL in the payload', { payload: { text: NUL } }, 'payload'],
    ['a lone surrogate in the payload', { payload: { text: LONE_SURROGATE } }, 'payload'],
    ['NUL in a header', { headers: { trace: NUL } }, 'headers'],
    ['NUL in the key', { key: NUL }, 'key'],
    ['NUL in the correlation id', { correlationId: NUL }, 'correlationId'],
  ])('rejects a received event with %s for good', async (_name, overrides, field) => {
    const bus = await createBus(() => undefined);
    const failure = await bus
      .receive(createEnvelope({ type: 'parsed.v1', ...overrides }))
      .catch((error: unknown) => error);
    expect(failure).toBeInstanceOf(NonRetryableError);
    expect(failure).toBeInstanceOf(EventValidationError);
    expect((failure as EventValidationError).issues[0]!.path).toEqual([field]);
  });

  it('names the field of a payload that serializes differently on its own', async () => {
    const payload = { toJSON: (key: string) => (key === 'payload' ? { text: NUL } : {}) };
    const bus = await createBus(() => undefined);
    await expect(bus.receive(createEnvelope({ type: 'parsed.v1', payload }))).rejects.toMatchObject(
      { issues: [{ path: ['payload'] }] },
    );
  });

  it('stores a valid surrogate pair the application wrote as escapes', async () => {
    const { rawJSON } = JSON as unknown as { rawJSON(text: string): unknown };
    const payload = { text: rawJSON(String.raw`"\ud83d\ude00"`) };
    const bus = await createBus(() => undefined);
    await expect(bus.receive(createEnvelope({ type: 'parsed.v1', payload }))).resolves.toBe(
      'accepted',
    );
  });

  it('stores text that only looks like an escape, and whole emoji', async () => {
    const text = String.raw`\u0000 \ud83d` + ' 😀';
    const bus = await createBus(() => undefined);
    await expect(
      bus.receive(createEnvelope({ type: 'parsed.v1', payload: { text } })),
    ).resolves.toBe('accepted');
  });
});
