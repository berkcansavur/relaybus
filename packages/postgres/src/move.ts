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

type Names = ReturnType<typeof resolvePostgresNames>;

/** A string literal; standard_conforming_strings (on since PostgreSQL 9.1) makes doubled quotes the only escape. */
function literal(value: string): string {
  if (value.includes('\0')) {
    throw new ConfigurationError('handler names cannot contain a NUL character');
  }
  return `'${value.replaceAll("'", "''")}'`;
}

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

/**
 * The deliveries of `handlers` in the in-flight lists of the source lanes: `held` under a live lease
 * (a worker is running them), `lost` under an expired one (their worker is gone, and its attempt is
 * charged as a lane takeover would). The lanes are fenced before this runs, so the lists are final.
 */
function inFlightCtes(source: Names, handlerList: string): string {
  const flying = (lease: string): string => `SELECT delivery.id, delivery.handler, delivery.key
  FROM ${source.lanes} AS lane
  CROSS JOIN LATERAL unnest(lane.in_flight) AS flying (id)
  JOIN ${source.deliveries} AS delivery ON delivery.id = flying.id AND delivery.status = 'pending'
  WHERE delivery.handler = ANY (${handlerList}) AND ${lease}`;
  return `held AS MATERIALIZED (
  ${flying('lane.lease_expires_at > now()')}
), lost AS MATERIALIZED (
  ${flying('(lane.lease_expires_at IS NULL OR lane.lease_expires_at <= now())')}
)`;
}

/**
 * The deliveries to move, locked, and per event the handlers of the service the destination lists:
 * the moved ones and the ones that already completed, so a republish to the destination runs neither
 * again; a handler with a delivery left behind is not listed, so a later run still moves it. A held
 * delivery stays, and so does every delivery of its handler and key: moving a follower would let it
 * run before its predecessor.
 */
function movingCtes(source: Names, handlerList: string): string {
  return `${inFlightCtes(source, handlerList)}, moving AS MATERIALIZED (
  SELECT delivery.*, delivery.id IN (SELECT lost.id FROM lost) AS lost
  FROM ${source.deliveries} AS delivery
  WHERE delivery.handler = ANY (${handlerList})
    AND delivery.status IN ('pending', 'dead')
    AND delivery.id NOT IN (SELECT held.id FROM held)
    AND NOT EXISTS (
      SELECT 1 FROM held WHERE held.handler = delivery.handler AND held.key = delivery.key
    )
  FOR UPDATE OF delivery
), moving_handlers AS MATERIALIZED (
  SELECT event.id AS event_id, ARRAY(
    SELECT DISTINCT listed.handler FROM unnest(event.handlers) AS listed (handler)
    WHERE listed.handler = ANY (${handlerList})
      AND NOT EXISTS (
        SELECT 1 FROM ${source.deliveries} AS staying
        WHERE staying.event_id = event.id AND staying.handler = listed.handler
          AND staying.status IN ('pending', 'dead') AND staying.id NOT IN (SELECT moving.id FROM moving)
      )
    ORDER BY 1
  ) AS handlers
  FROM ${source.events} AS event
  WHERE event.id IN (SELECT moving.event_id FROM moving)
)`;
}

/**
 * Inserts the events, merging the moved handlers into the handler list of an event the destination
 * already has, copies the completion time of each moved event (purge keeps an event with completed
 * work until it is old enough), and raises the key sequences of the destination to at least those of
 * the source.
 */
function eventCtes(source: Names, target: Names): string {
  return `moved_events AS (
  INSERT INTO ${target.events} AS existing
    (id, type, source, key, sequence, payload, headers, correlation_id, causation_id, occurred_at, created_at, handlers)
  SELECT event.id, event.type, event.source, event.key, event.sequence, event.payload::json, event.headers::json,
    event.correlation_id, event.causation_id, event.occurred_at, event.created_at, moving_handlers.handlers
  FROM ${source.events} AS event
  JOIN moving_handlers ON moving_handlers.event_id = event.id
  ORDER BY event.id
  ON CONFLICT (id) DO UPDATE SET handlers = ARRAY(
    SELECT DISTINCT merged.handler FROM unnest(existing.handlers || EXCLUDED.handlers) AS merged (handler) ORDER BY 1
  )
  RETURNING existing.id
), moved_completions AS (
  INSERT INTO ${target.eventCompletions} AS existing (event_id, completed_at)
  SELECT completion.event_id, completion.completed_at
  FROM ${source.eventCompletions} AS completion
  JOIN moving_handlers ON moving_handlers.event_id = completion.event_id
  ORDER BY completion.event_id
  ON CONFLICT (event_id) DO UPDATE SET completed_at = GREATEST(existing.completed_at, EXCLUDED.completed_at)
  RETURNING existing.event_id
), moved_sequences AS (
  INSERT INTO ${target.keySequences} AS existing (key, sequence)
  SELECT key_sequence.key, key_sequence.sequence
  FROM ${source.keySequences} AS key_sequence
  WHERE key_sequence.key IN (SELECT key FROM moving WHERE key IS NOT NULL)
  ORDER BY key_sequence.key
  ON CONFLICT (key) DO UPDATE SET sequence = GREATEST(existing.sequence, EXCLUDED.sequence)
  RETURNING existing.key
)`;
}

/**
 * Inserts the deliveries with the lane of their key in the destination. A delivery whose handler the
 * destination already lists for its event (it ran there, or is queued there) is not inserted: the
 * source row is a duplicate of it, and is deleted with the others.
 */
function deliveryCtes(source: Names, target: Names): string {
  return `moved_deliveries AS (
  INSERT INTO ${target.deliveries}
    (id, event_id, handler, lane, claims, status, attempts, available_at, last_error, key, sequence, created_at, updated_at)
  SELECT moving.id, moving.event_id, moving.handler, ${laneExpression('moving.key', 'moving.event_id')},
    moving.claims + moving.lost::int, moving.status, moving.attempts + moving.lost::int, moving.available_at, moving.last_error, moving.key, moving.sequence,
    moving.created_at, moving.updated_at
  FROM moving
  WHERE NOT EXISTS (
    SELECT 1 FROM ${target.events} AS known
    WHERE known.id = moving.event_id AND moving.handler = ANY (known.handlers)
  )
  ORDER BY moving.event_id, moving.handler
  ON CONFLICT (event_id, handler) DO NOTHING
  RETURNING id
), removed AS (
  DELETE FROM ${source.deliveries} AS delivery
  USING moving
  WHERE delivery.id = moving.id
  RETURNING delivery.id
)`;
}

/**
 * A script that moves the pending and dead deliveries of `handlers`, with their events and the key
 * sequences of their keys, from tables several services share to tables of the service's own, and
 * deletes those deliveries from the shared tables. It is two statements that must run in one
 * transaction: send the script as one query (PostgreSQL runs a query of several statements as one
 * transaction, and rolls all of it back on an error), or use `psql --single-transaction -f`. Its last
 * result has the counts. It can run again: a second run moves only what was published since.
 *
 * It first locks the shared `lanes` table, which holds every worker of every service on those tables
 * from claiming or completing until it commits (publishing goes on), and the destination's events and
 * key sequences, which holds publishing to the destination; then it moves with a fresh snapshot, so no
 * worker picks a delivery and no publish adds a handler while it moves. A delivery a live lease holds in
 * flight stays until its worker is done, and so does every delivery of its handler and key behind it;
 * run the script again once the service's old processes are gone. A delivery in flight under an expired
 * lease moves with its lost attempt counted, as a lane takeover would count it.
 *
 * Every moved delivery gets the lane of its key in the destination. Completed history, and the events
 * themselves, stay in `from`: other services' deliveries may still need an event, and `purge` deletes
 * the ones nothing references once they are old enough. Ordering of a key holds across the move when no
 * process publishes that key to both sets of tables at the same time.
 */
export function createPostgresMoveSql({ from, to, handlers }: PostgresMoveOptions): string {
  const source = resolvePostgresNames(from);
  const target = resolvePostgresNames(to);
  validate(source, target);
  if (handlers.length === 0) {
    throw new ConfigurationError('handlers must name at least one handler');
  }
  const handlerList = `ARRAY[${handlers.map(literal).join(', ')}]::text[]`;
  return `LOCK TABLE ${source.lanes} IN EXCLUSIVE MODE;
LOCK TABLE ${target.keySequences}, ${target.events} IN SHARE ROW EXCLUSIVE MODE;
WITH ${movingCtes(source, handlerList)}, ${eventCtes(source, target)}, ${deliveryCtes(source, target)}
SELECT
  (SELECT count(*) FROM removed)::int AS removed_deliveries,
  (SELECT count(*) FROM moved_deliveries)::int AS moved_deliveries,
  (SELECT count(*) FROM moved_events)::int AS moved_events,
  (SELECT count(*) FROM moved_sequences)::int AS moved_key_sequences`;
}
