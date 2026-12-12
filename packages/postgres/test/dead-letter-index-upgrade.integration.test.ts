import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { PostgresEventStore, resolvePostgresNames } from '../src/index.js';
import { version040SchemaMarker } from '../src/schema.js';
import { SetupStatements } from '../src/statements-setup.js';
import { startDatabase, uniqueSchema, type TestDatabase } from './support/postgres-container.js';

let database: TestDatabase;

beforeAll(async () => {
  database = await startDatabase();
});

afterAll(async () => {
  await database.stop();
});

async function downgradeToVersion130(schema: string): Promise<void> {
  await database.pool.query(
    `CREATE INDEX "relaybus_deliveries_dead_idx" ON "${schema}"."relaybus_deliveries" (updated_at, id) WHERE status = 'dead'`,
  );
  await database.pool.query(`DROP INDEX "${schema}"."relaybus_deliveries_dead_lane_idx"`);
}

async function deadLetterIndexes(schema: string): Promise<string[]> {
  const indexes = await database.pool.query<{ indexdef: string }>(
    `SELECT indexdef FROM pg_indexes
     WHERE schemaname = $1 AND tablename = 'relaybus_deliveries' AND indexname LIKE '%dead%'`,
    [schema],
  );
  return indexes.rows.map((row) =>
    row.indexdef.replace(`"${schema}".`, '').replace(`${schema}.`, ''),
  );
}

describe('dead-letter index upgrade from 1.3.0', () => {
  it('replaces the dead-letter index of 1.3.0 by one that starts with the lane', async () => {
    const schema = uniqueSchema();
    const store = new PostgresEventStore({ pool: database.pool, schema });
    await store.setup();
    await downgradeToVersion130(schema);

    await store.setup();
    await store.setup();

    expect(await deadLetterIndexes(schema)).toEqual([
      "CREATE INDEX relaybus_deliveries_dead_lane_idx ON relaybus_deliveries USING btree (lane, updated_at, id) WHERE (status = 'dead'::text)",
    ]);
  });

  it('finds nothing to do after the indexes were swapped concurrently beforehand', async () => {
    const schema = uniqueSchema();
    const store = new PostgresEventStore({ pool: database.pool, schema });
    await store.setup();
    await downgradeToVersion130(schema);
    await database.pool.query(
      `CREATE INDEX CONCURRENTLY IF NOT EXISTS "relaybus_deliveries_dead_lane_idx"
         ON "${schema}"."relaybus_deliveries" (lane, updated_at, id) WHERE status = 'dead'`,
    );
    await database.pool.query(
      `DROP INDEX CONCURRENTLY IF EXISTS "${schema}"."relaybus_deliveries_dead_idx"`,
    );

    const state = await database.pool.query(
      new SetupStatements(resolvePostgresNames({ schema })).schemaCurrent,
      [version040SchemaMarker({ schema })],
    );
    expect(state.rows[0]).toEqual({
      marked: true,
      payload_json: true,
      lane_scopes: true,
      dead_letter_index: true,
      no_legacy_dead_letter_index: true,
    });
    await store.setup();
    expect(await deadLetterIndexes(schema)).toHaveLength(1);
  });

  it('rebuilds a dead-letter index that a failed concurrent build left invalid', async () => {
    const schema = uniqueSchema();
    const store = new PostgresEventStore({ pool: database.pool, schema });
    await store.setup();
    await database.pool.query(
      `UPDATE pg_catalog.pg_index SET indisvalid = false
       WHERE indexrelid = '"${schema}"."relaybus_deliveries_dead_lane_idx"'::regclass`,
    );

    await store.setup();

    const valid = await database.pool.query<{ indisvalid: boolean }>(
      `SELECT indisvalid FROM pg_catalog.pg_index
       WHERE indexrelid = '"${schema}"."relaybus_deliveries_dead_lane_idx"'::regclass`,
    );
    expect(valid.rows).toEqual([{ indisvalid: true }]);
  });
});
