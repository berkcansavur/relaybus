import { expect, it } from 'vitest';
import { ClaimPlanner } from '../src/dispatch/claim-planner.js';
import { InFlightDeliveries } from '../src/dispatch/in-flight-deliveries.js';
import type { HandlerRegistration } from '../src/handler-registry.js';

const ROUNDS = 600;
const SLOTS = 2;
/** Rounds a delivery of each handler runs: full handlers drop out of a round in a repeating pattern. */
const RUN_TIMES: Readonly<Record<string, number>> = { slow: 2, quick: 1, slower: 2 };

it('keeps claiming for every handler with a backlog, whatever the others are running', () => {
  const inFlight = new InFlightDeliveries();
  const planner = new ClaimPlanner(inFlight);
  const registrations = Object.keys(RUN_TIMES).map(
    (id) => ({ concurrency: 1, claimIds: [id] }) as unknown as HandlerRegistration,
  );
  const claims: Record<string, number> = { slow: 0, quick: 0, slower: 0 };
  const endings = new Map<number, Array<() => void>>();
  for (let round = 0; round < ROUNDS; round += 1) {
    endings.get(round)?.forEach((end) => end());
    let free = SLOTS - inFlight.size;
    for (const { handlers } of free > 0 ? planner.nextRound(registrations) : []) {
      const handler = handlers[0]!;
      const delivery = {
        handler,
        controller: new AbortController(),
        settled: Promise.resolve(),
      };
      inFlight.add(delivery);
      claims[handler]! += 1;
      const endsAt = round + RUN_TIMES[handler]!;
      endings.set(endsAt, [...(endings.get(endsAt) ?? []), () => inFlight.delete(delivery)]);
      free -= 1;
      if (free === 0) {
        break;
      }
    }
  }
  expect(Math.min(...Object.values(claims))).toBeGreaterThan(ROUNDS / 6);
});
