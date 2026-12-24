import type { HandlerRegistration } from '../handler-registry.js';
import type { InFlightDeliveries } from './in-flight-deliveries.js';

/** Handlers claimed for together, and how many deliveries they may take right now. */
export interface ClaimGroup {
  readonly handlers: string[];
  readonly room: () => number;
}

/**
 * Splits the claims of a dispatcher by concurrency limit: one group per handler with a limit, and one
 * for every handler without. A group may use all the free slots, so the group claimed for longest ago
 * goes first: one with a backlog cannot keep the others from being claimed for.
 */
export class ClaimPlanner {
  readonly #inFlight: InFlightDeliveries;
  /** The turn each group was last claimed for in, by its first handler. */
  readonly #lastTurns = new Map<string, number>();
  #turn = 0;

  constructor(inFlight: InFlightDeliveries) {
    this.#inFlight = inFlight;
  }

  /** The groups with room, the one claimed for longest ago first. Taking a group uses up its turn. */
  *nextRound(registrations: readonly HandlerRegistration[]): Generator<ClaimGroup> {
    const groups = this.#groups(registrations)
      .filter((group) => group.room() > 0)
      .sort((one, other) => this.#lastTurnOf(one) - this.#lastTurnOf(other));
    for (const group of groups) {
      this.#turn += 1;
      this.#lastTurns.set(group.handlers[0]!, this.#turn);
      yield group;
    }
  }

  #lastTurnOf(group: ClaimGroup): number {
    return this.#lastTurns.get(group.handlers[0]!) ?? 0;
  }

  #groups(registrations: readonly HandlerRegistration[]): ClaimGroup[] {
    const groups: ClaimGroup[] = [];
    const unlimited: string[] = [];
    for (const registration of registrations) {
      const { concurrency, claimIds } = registration;
      if (concurrency === null) {
        unlimited.push(...claimIds);
      } else {
        groups.push({
          handlers: [...claimIds],
          room: () => concurrency - this.#inFlight.countOf(registration),
        });
      }
    }
    if (unlimited.length > 0) {
      groups.push({ handlers: unlimited, room: () => Number.POSITIVE_INFINITY });
    }
    return groups;
  }
}
