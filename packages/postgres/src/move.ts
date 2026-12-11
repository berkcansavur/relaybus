import { ConfigurationError } from '@relaybus/core';
import { resolvePostgresNames, type PostgresSchemaOptions } from './names.js';
import { laneExpression } from './sql-fragments.js';

/** What {@link createPostgresMoveSql} moves, and from where to where. */
export interface PostgresMoveOptions {
  /** The tables the deliveries are in now: usually the ones several services share. */
  readonly from: PostgresSchemaOptions;
  /** The service's own tables, created beforehand (`setup()` or {@link createPostgresSchemaSql}). Default lane scope only. */
  readonly to: PostgresSchemaOptions;
  /** The handlers of the service: their pending and dead deliveries move, every other delivery stays. */
  readonly handlers: readonly string[];
}

/** A string literal; standard_conforming_strings (on since PostgreSQL 9.1) makes doubled quotes the only escape. */
function literal(value: string): string {
  if (value.includes('\0')) {
    throw new ConfigurationError('handler names cannot contain a NUL character');
  }
  return `'${value.replaceAll("'", "''")}'`;
}

type Names = ReturnType<typeof resolvePostgresNames>;

function validate(source: Names, target: Names): void {
  if (source.deliveries === target.deliveries) {
    throw new ConfigurationError(`from and to name the same tables (${source.deliveries})`);
  }
  if (target.laneScope !== undefined) {
    throw new ConfigurationError(
      'to must use the default lane scope: the moved deliveries get lanes 0 to 255',
    );
  }
}

/** The deliveries to move, locked; one that a live lease holds in flight is skipped. */
function movingCte(source: Names, handlerList: string): string {
  return `moving AS MATERIALIZED (
  SELECT delivery.*
  FROM ${source.deliveries} AS delivery
  WHERE delivery.handler = ANY (${handlerList})
    AND delivery.status IN ('pending', 'dead')
    AND NOT EXISTS (
      SELECT 1 FROM ${source.lanes} AS lane
      WHERE lane.lane = delivery.lane AND delivery.id = ANY (lane.in_flight) AND lane.lease_expires_at > now()
    )
  FOR UPDATE OF delivery SKIP LOCKED
)`;
}

function insertCtes(source: Names, target: Names): string {
  return `moved_events AS (
  INSERT INTO ${target.events}
    (id, type, source, key, sequence, payload, headers, correlation_id, causation_id, occurred_at, created_at, handlers)
  SELECT event.id, event.type, event.source, event.key, event.sequence, event.payload::json, event.headers::json,
    event.correlation_id, event.causation_id, event.occurred_at, event.created_at,
    ARRAY(SELECT DISTINCT moving.handler FROM moving WHERE moving.event_id = event.id ORDER BY 1)
  FROM ${source.events} AS event
  WHERE event.id IN (SELECT event_id FROM moving)
  ON CONFLICT (id) DO NOTHING
  RETURNING id
), moved_sequences AS (
  INSERT INTO ${target.keySequences} AS target (key, sequence)
  SELECT key_sequence.key, key_sequence.sequence
  FROM ${source.keySequences} AS key_sequence
  WHERE key_sequence.key IN (SELECT key FROM moving WHERE key IS NOT NULL)
  ON CONFLICT (key) DO UPDATE SET sequence = GREATEST(target.sequence, EXCLUDED.sequence)
  RETURNING key
), moved_deliveries AS (
  INSERT INTO ${target.deliveries}
    (id, event_id, handler, lane, claims, status, attempts, available_at, last_error, key, sequence, created_at, updated_at)
  SELECT moving.id, moving.event_id, moving.handler, ${laneExpression('moving.key', 'moving.event_id')}, moving.claims,
    moving.status, moving.attempts, moving.available_at, moving.last_error, moving.key, moving.sequence,
    moving.created_at, moving.updated_at
  FROM moving
  ON CONFLICT (id) DO NOTHING
  RETURNING id
)`;
}

/** Deletes the moved deliveries, and each of their events nothing else in the source still needs. */
function removalCtes(source: Names): string {
  return `removed AS (
  DELETE FROM ${source.deliveries} AS delivery
  USING moving
  WHERE delivery.id = moving.id
  RETURNING delivery.event_id
), removed_events AS (
  DELETE FROM ${source.events} AS event
  WHERE event.id IN (SELECT event_id FROM removed)
    AND NOT EXISTS (
      SELECT 1 FROM ${source.deliveries} AS other
      WHERE other.event_id = event.id AND other.id NOT IN (SELECT id FROM moving)
    )
    AND NOT EXISTS (SELECT 1 FROM ${source.eventCompletions} AS completion WHERE completion.event_id = event.id)
  RETURNING event.id
)`;
}

/**
 * One SQL statement that moves the pending and dead deliveries of `handlers`, with their events and the
 * key sequences of their keys, from tables several services share to tables of the service's own, and
 * deletes them from the shared tables. The statement is atomic and can run again: a second run moves
 * only what was published to the shared tables since. A delivery that a live lease holds in flight stays
 * where it is until its worker is done; run the statement again once the service's old processes are gone.
 *
 * Every moved delivery gets the lane of its key in the destination, so the destination store can lease
 * it. Completed history and the events that other services' deliveries still need stay in `from`; an
 * event left without any delivery or completion record there is deleted. Ordering of a key holds across
 * the move when no process publishes that key to both sets of tables at the same time.
 */
export function createPostgresMoveSql({ from, to, handlers }: PostgresMoveOptions): string {
  const source = resolvePostgresNames(from);
  const target = resolvePostgresNames(to);
  validate(source, target);
  if (handlers.length === 0) {
    throw new ConfigurationError('handlers must name at least one handler');
  }
  const handlerList = `ARRAY[${handlers.map(literal).join(', ')}]::text[]`;
  return `WITH ${movingCte(source, handlerList)}, ${insertCtes(source, target)}, ${removalCtes(source)}
SELECT
  (SELECT count(*) FROM moved_deliveries)::int AS moved_deliveries,
  (SELECT count(*) FROM moved_events)::int AS moved_events,
  (SELECT count(*) FROM moved_sequences)::int AS moved_key_sequences,
  (SELECT count(*) FROM removed_events)::int AS removed_events`;
}
