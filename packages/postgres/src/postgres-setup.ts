import { resolvePostgresNames, type PostgresSchemaOptions } from './names.js';
import { type PostgresStoreState } from './postgres-store-state.js';
import {
  dropLegacyDeadLetterIndex,
  upgradeDeadLetterIndex,
  upgradeLaneScopes,
  upgradePayloadToJson,
} from './schema.js';

/** What the catalog says about the schema (see {@link SetupStatements.schemaCurrent}). */
type SchemaState = {
  /** The lane table carries the schema marker, which 0.4.0 writes too. */
  readonly marked: boolean;
  /** The payload and headers columns are `json`. */
  readonly payloadJson: boolean;
  /** The lane table has its `scope` column. */
  readonly laneScopes: boolean;
  /** The dead-letter index on the lane exists, valid, and the one of 1.3.0 is gone. */
  readonly deadLetterIndex: boolean;
};

/**
 * Brings the schema to the current statements under the setup lock (see
 * {@link PostgresEventStore.setup}): first the payload conversion, the lane scope upgrade, the drop of
 * the dead-letter index of 1.3.0 and the dead-letter index upgrade, each in a transaction of its own,
 * then the other statements, unless the schema carries the marker, which 0.4.0 writes too and which
 * then needs only those upgrades.
 */
export class PostgresSetup<TTransaction> {
  readonly #state: PostgresStoreState<TTransaction>;
  /** The conversion of `jsonb` payload columns. */
  readonly #payloadUpgrade: string;
  /** The lane scope upgrade. */
  readonly #laneScopesUpgrade: string;
  /** The drop of the dead-letter index of 1.3.0. */
  readonly #legacyDeadLetterIndexDrop: string;
  /** The dead-letter index upgrade. */
  readonly #deadLetterIndexUpgrade: string;

  constructor(state: PostgresStoreState<TTransaction>, options: PostgresSchemaOptions) {
    this.#state = state;
    const names = resolvePostgresNames(options);
    this.#payloadUpgrade = upgradePayloadToJson(names);
    this.#laneScopesUpgrade = upgradeLaneScopes(names);
    this.#legacyDeadLetterIndexDrop = dropLegacyDeadLetterIndex(names);
    this.#deadLetterIndexUpgrade = upgradeDeadLetterIndex(names);
  }

  /** Implements {@link PostgresEventStore.setup}. */
  async run(): Promise<void> {
    // DDL on a current schema would still lock the tables, and those locks deadlock with running claims.
    if (isCurrent(await this.#schemaState())) {
      return;
    }
    await this.#underSetupLock(async (transaction) => {
      await this.#run(this.#payloadUpgrade, transaction);
    });
    await this.#underSetupLock(async (transaction) => {
      await this.#run(this.#laneScopesUpgrade, transaction);
    });
    await this.#underSetupLock(async (transaction) => {
      await this.#run(this.#legacyDeadLetterIndexDrop, transaction);
    });
    await this.#underSetupLock(async (transaction) => {
      await this.#run(this.#deadLetterIndexUpgrade, transaction);
    });
    await this.#underSetupLock(async (transaction, schema) => {
      // A setup of an earlier version may have created the schema since the first steps released the lock.
      if (schema.marked) {
        await this.#run(this.#payloadUpgrade, transaction);
        await this.#run(this.#laneScopesUpgrade, transaction);
        await this.#run(this.#legacyDeadLetterIndexDrop, transaction);
        await this.#run(this.#deadLetterIndexUpgrade, transaction);
        return;
      }
      for (const statement of this.#state.schemaStatements) {
        await this.#run(statement, transaction);
      }
    });
  }

  /**
   * Runs `work` in a transaction under the setup lock, unless the schema became current. The
   * payload conversion goes first in a transaction of its own, so it holds no other table lock
   * while it waits for the event table (a completion locks deliveries before the event rows), and the
   * lane scope upgrade likewise holds no lock but the lane table's while it waits for running claims,
   * and the drop of the old dead-letter index and the build of the new one each take a single lock on the
   * delivery table, so neither upgrades a lock it holds while a claim waits on it.
   */
  async #underSetupLock(
    work: (transaction: TTransaction, schema: SchemaState) => Promise<void>,
  ): Promise<void> {
    await this.#state.executor.transaction(async (transaction) => {
      await this.#state.executor.query(
        this.#state.statements.setup.setupLock,
        [this.#state.setupLockKey],
        transaction,
      );
      const schema = await this.#schemaState(transaction);
      if (!isCurrent(schema)) {
        await work(transaction, schema);
      }
    });
  }

  async #run(statement: string, transaction: TTransaction): Promise<void> {
    await this.#state.executor.query(statement, [], transaction);
  }

  async #schemaState(transaction?: TTransaction): Promise<SchemaState> {
    const rows = await this.#state.executor.query(
      this.#state.statements.setup.schemaCurrent,
      [this.#state.schemaMarker],
      transaction,
    );
    return {
      marked: rows[0]!['marked'] === true,
      payloadJson: rows[0]!['payload_json'] === true,
      laneScopes: rows[0]!['lane_scopes'] === true,
      deadLetterIndex:
        rows[0]!['dead_letter_index'] === true && rows[0]!['no_legacy_dead_letter_index'] === true,
    };
  }
}

/**
 * Current: the marker is there, the payload columns are converted, the lane table has scopes and the
 * dead-letter index is on the lane.
 */
function isCurrent(schema: SchemaState): boolean {
  return schema.marked && schema.payloadJson && schema.laneScopes && schema.deadLetterIndex;
}
