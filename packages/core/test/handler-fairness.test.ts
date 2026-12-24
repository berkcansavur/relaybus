import { afterEach, describe, expect, it } from 'vitest';
import {
  InMemoryEventStore,
  RelayBus,
  defineEvent,
  type ClaimRequest,
  type ClaimedDelivery,
} from '@relaybus/core';
import { waitFor } from './helpers.js';

class Limited extends defineEvent<object>('limited.v1') {}
class Other extends defineEvent<object>('other.v1') {}

const CONCURRENCY = 2;

let bus: RelayBus | undefined;

afterEach(async () => {
  await bus?.stop();
  bus = undefined;
});

/** A bus whose first handler may use every slot of the dispatcher. */
function createBus(
  onLimited: () => Promise<void>,
  otherConcurrency?: number,
  store = new InMemoryEventStore(),
) {
  const ran: string[] = [];
  const created = new RelayBus({
    store,
    dispatcher: { concurrency: CONCURRENCY, pollInterval: '10ms' },
    logger: { log: () => undefined, warn: () => undefined, error: () => undefined },
  });
  created.subscribe(
    Limited,
    async () => {
      ran.push('limited');
      await onLimited();
    },
    { id: 'limited', concurrency: CONCURRENCY },
  );
  created.subscribe(Other, async () => void ran.push('other'), {
    id: 'other',
    ...(otherConcurrency === undefined ? {} : { concurrency: otherConcurrency }),
  });
  bus = created;
  return { bus: created, ran };
}

describe('handlers sharing a dispatcher', () => {
  it.each([undefined, CONCURRENCY])(
    'runs a handler (concurrency %s) next to an idle one that may use every slot',
    async (otherConcurrency) => {
      const { bus, ran } = createBus(async () => undefined, otherConcurrency);
      await bus.start();
      await bus.transaction(async () => {
        await bus.publishAll([new Other({}), new Other({}), new Other({})]);
      });
      await waitFor(() => ran.length === 3);
      expect(ran).toEqual(['other', 'other', 'other']);
    },
  );

  it('drains the events of every handler', async () => {
    const { bus, ran } = createBus(async () => undefined);
    await bus.transaction(async () => {
      await bus.publishAll([new Other({}), new Other({}), new Other({})]);
    });
    expect(await bus.drain()).toBe(3);
    expect(ran).toHaveLength(3);
  });

  it('gives another handler its turn while one works through a backlog', async () => {
    const { bus, ran } = createBus(async () => undefined);
    await bus.transaction(async () => {
      await bus.publishAll([...Array.from({ length: 20 }, () => new Limited({})), new Other({})]);
    });
    await bus.drain();
    expect(ran).toHaveLength(21);
    expect(ran.indexOf('other')).toBeLessThan(2 * CONCURRENCY + 1);
  });

  it('claims for no further handler once it was stopped', async () => {
    const claimed: string[][] = [];
    let answer = (): void => undefined;
    class SlowStore extends InMemoryEventStore {
      override async claim(request: ClaimRequest): Promise<ClaimedDelivery[]> {
        claimed.push([...request.handlers]);
        await new Promise<void>((resolve) => (answer = resolve));
        return super.claim(request);
      }
    }
    const { bus } = createBus(async () => undefined, CONCURRENCY, new SlowStore());
    await bus.start();
    await waitFor(() => claimed.length === 1);
    await bus.stop({ timeout: '20ms' });
    answer();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(claimed).toHaveLength(1);
  });

  it('claims for nobody by hand after a stop that gave up', async () => {
    const claimed: string[][] = [];
    let answer = (): void => undefined;
    class SlowStore extends InMemoryEventStore {
      override async claim(request: ClaimRequest): Promise<ClaimedDelivery[]> {
        claimed.push([...request.handlers]);
        await new Promise<void>((resolve) => (answer = resolve));
        return super.claim(request);
      }
    }
    const { bus } = createBus(async () => undefined, CONCURRENCY, new SlowStore());
    const byHand = bus.runOnce();
    await waitFor(() => claimed.length === 1);
    const answerByHand = answer;
    await bus.start();
    await waitFor(() => claimed.length === 2);
    await bus.stop({ timeout: '20ms' });
    answerByHand();
    expect(await byHand).toBe(0);
    expect(await bus.runOnce()).toBe(0);
    expect(claimed).toHaveLength(2);
  });

  it('refills a slot that frees up while the round claims for other handlers', async () => {
    const wait = (milliseconds: number) =>
      new Promise<void>((resolve) => setTimeout(resolve, milliseconds));
    class RemoteStore extends InMemoryEventStore {
      override async claim(request: ClaimRequest): Promise<ClaimedDelivery[]> {
        await wait(5);
        return super.claim(request);
      }
    }
    const created = new RelayBus({
      store: new RemoteStore(),
      dispatcher: { concurrency: 4, pollInterval: '30s' },
      logger: { log: () => undefined, warn: () => undefined, error: () => undefined },
    });
    bus = created;
    let release = (): void => undefined;
    const held = new Promise<void>((resolve) => (release = resolve));
    let done = 0;
    class Busy extends defineEvent<object>('busy.v1') {}
    created.subscribe(Limited, async () => void (done += 1), { id: 'keyed', concurrency: 1 });
    created.subscribe(Busy, () => held, { id: 'busy', concurrency: 2 });
    for (const id of ['idle-1', 'idle-2', 'idle-3']) {
      created.subscribe(Other, async () => undefined, { id, concurrency: 1 });
    }
    await created.transaction(async () => {
      await created.publishAll([new Busy({}), new Busy({})]);
      await created.publishAll(
        Array.from({ length: 20 }, () => new Limited({})),
        { key: 'one' },
      );
    });
    await created.start();
    try {
      await waitFor(() => done === 20);
    } finally {
      release();
    }
  });
});
