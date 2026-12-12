import { describe, expect, it } from 'vitest';
import {
  PostgresEventStore,
  createPostgresSchemaStatements,
  type PostgresExecutor,
} from '../src/index.js';
import { version040SchemaMarker } from '../src/schema.js';

const MARKER = /'(relaybus schema [0-9a-f]+)'/;

/**
 * A schema as the setup check sees it: the lane table comment, whether the payload is `json`, whether
 * the lane table has its `scope` column and whether the dead-letter index is on the lane.
 */
type Schema = {
  comment: string | null;
  payloadJson: boolean;
  laneScopes: boolean;
  deadLetterIndex: boolean;
};

/** A schema 0.4.0 created: its marker, `jsonb` payload columns and no lane scopes. */
const VERSION_040: Schema = {
  comment: version040SchemaMarker(),
  payloadJson: false,
  laneScopes: false,
  deadLetterIndex: false,
};

/** A schema 0.4.1 to 1.1.0 created or upgraded to: `json` payload columns and no lane scopes. */
const VERSION_110: Schema = { ...VERSION_040, payloadJson: true };

/** A schema 1.2.0 to 1.3.0 created or upgraded to: lane scopes and the dead-letter index of 1.3.0. */
const VERSION_130: Schema = { ...VERSION_110, laneScopes: true };

/** A current schema. */
const CURRENT: Schema = { ...VERSION_130, deadLetterIndex: true };

const PAYLOAD_STEP = 'DO $relaybus_payload_json$';
const LANE_SCOPES_STEP = 'DO $relaybus_lane_scopes$';
const DEAD_LETTER_STEP = 'DO $relaybus_dead_letter_index$';
const LEGACY_DROP_STEP = 'DROP INDEX IF EXISTS "public"."relaybus_deliveries_dead_idx"';
const UPGRADES = [[PAYLOAD_STEP], [LANE_SCOPES_STEP], [LEGACY_DROP_STEP], [DEAD_LETTER_STEP]];

/**
 * An executor that answers the schema check from a simulated lane table comment and payload column
 * type, and records the other statements of each transaction. `beforeTransaction` runs before the
 * n-th transaction starts, as another process holding the setup lock in between would.
 */
function scriptedDatabase(
  initial: Schema,
  beforeTransaction: (index: number) => Schema | null = () => null,
) {
  let schema = { ...initial };
  const transactions: string[][] = [];
  const executor: PostgresExecutor<string[]> = {
    async transaction(work) {
      schema = beforeTransaction(transactions.length) ?? schema;
      const statements: string[] = [];
      transactions.push(statements);
      return work(statements);
    },
    async query(sql, parameters, transaction) {
      if (sql.includes('AS payload_json')) {
        return [
          {
            marked: parameters[0] === schema.comment,
            payload_json: schema.payloadJson,
            lane_scopes: schema.laneScopes,
            dead_letter_index: schema.deadLetterIndex,
            no_legacy_dead_letter_index: true,
          },
        ];
      }
      if (sql.startsWith(PAYLOAD_STEP)) {
        schema = { ...schema, payloadJson: true };
      }
      if (sql.startsWith(LANE_SCOPES_STEP)) {
        schema = { ...schema, laneScopes: true };
      }
      if (sql.startsWith(DEAD_LETTER_STEP)) {
        schema = { ...schema, deadLetterIndex: true };
      }
      if (sql.startsWith('COMMENT ON TABLE')) {
        schema = { ...schema, comment: MARKER.exec(sql)![1]! };
      }
      if (!sql.includes('pg_advisory_xact_lock')) {
        transaction?.push(sql.split('\n')[0]!);
      }
      return [];
    },
  };
  return { executor, transactions, schema: () => schema };
}

describe('PostgresEventStore setup steps', () => {
  it('writes the marker 0.4.0 writes', () => {
    expect(MARKER.exec(createPostgresSchemaStatements().at(-1)!)![1]).toBe(
      version040SchemaMarker(),
    );
  });

  it('does nothing and takes no lock on a current schema', async () => {
    const database = scriptedDatabase(CURRENT);
    await new PostgresEventStore({ executor: database.executor }).setup();
    expect(database.transactions).toEqual([]);
  });

  it('on a 1.3.0 schema only moves the dead-letter index and keeps the marker', async () => {
    const database = scriptedDatabase(VERSION_130);
    await new PostgresEventStore({ executor: database.executor }).setup();
    expect(database.transactions).toEqual([...UPGRADES, []]);
    expect(database.schema()).toEqual(CURRENT);
  });

  it('on a 1.1.0 schema only adds the lane scopes and keeps the marker', async () => {
    const database = scriptedDatabase(VERSION_110);
    await new PostgresEventStore({ executor: database.executor }).setup();
    expect(database.transactions).toEqual([...UPGRADES, []]);
    expect(database.schema()).toEqual(CURRENT);
  });

  it('on a 0.4.0 schema only converts the payload columns, adds the lane scopes and keeps the marker', async () => {
    const database = scriptedDatabase(VERSION_040);
    await new PostgresEventStore({ executor: database.executor }).setup();
    expect(database.transactions).toEqual([...UPGRADES, []]);
    expect(database.schema()).toEqual(CURRENT);
  });

  it('recognizes a 0.4.0 schema that another process created between the steps', async () => {
    const database = scriptedDatabase(
      { comment: null, payloadJson: false, laneScopes: false, deadLetterIndex: false },
      (index) => (index === 4 ? VERSION_040 : null),
    );
    await new PostgresEventStore({ executor: database.executor }).setup();
    expect(database.transactions).toEqual([
      ...UPGRADES,
      [PAYLOAD_STEP, LANE_SCOPES_STEP, LEGACY_DROP_STEP, DEAD_LETTER_STEP],
    ]);
    expect(database.schema()).toEqual(CURRENT);
  });

  it('runs every schema statement on a new or older schema', async () => {
    const database = scriptedDatabase({
      comment: null,
      payloadJson: false,
      laneScopes: false,
      deadLetterIndex: false,
    });
    await new PostgresEventStore({ executor: database.executor }).setup();
    expect(database.transactions.slice(0, 4)).toEqual(UPGRADES);
    expect(database.transactions[4]).toHaveLength(createPostgresSchemaStatements().length);
    expect(database.schema()).toEqual(CURRENT);
  });

  it('runs every schema statement when an older schema has json payload columns', async () => {
    const database = scriptedDatabase({
      comment: 'relaybus schema older',
      payloadJson: true,
      laneScopes: false,
      deadLetterIndex: false,
    });
    await new PostgresEventStore({ executor: database.executor }).setup();
    expect(database.transactions[4]).toHaveLength(createPostgresSchemaStatements().length);
  });
});
