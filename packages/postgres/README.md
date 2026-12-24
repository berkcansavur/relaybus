# @relaybus/postgres

@relaybus/postgres is the PostgreSQL event store of relaybus, a reliable, storage-agnostic event bus for NestJS and Node.js: it writes the transactional outbox in your own transaction, with `pg`, Prisma, TypeORM, Drizzle, Knex or Kysely.

PostgreSQL event store for [relaybus](https://github.com/berkcansavur/relaybus): a transactional outbox with
lane leases, batched claim and completion, per-key ordering and fenced state changes. PostgreSQL 13 or newer.
Works with `pg`, Kysely, Knex, TypeORM, Drizzle and Prisma, so events are written in the **same transaction as your
business data**.

## Install

```bash
npm install @relaybus/core @relaybus/postgres pg
npm install -D @types/pg
# plus the library you already use (optional peers): kysely | knex | typeorm | drizzle-orm
```

## Usage

### `pg` (default)

```ts
import { Pool } from 'pg';
import { RelayBus } from '@relaybus/core';
import { PostgresEventStore } from '@relaybus/postgres';

const pool = new Pool({ connectionString: process.env.DATABASE_URL });
const bus = new RelayBus({ store: new PostgresEventStore({ pool }) });
bus.subscribe(
  OrderPlaced,
  async (event) => {
    /* ... */
  },
  { id: 'send-confirmation' },
);
await bus.start(); // creates tables unless setupStore: false

const client = await pool.connect();
try {
  await client.query('BEGIN');
  await client.query('INSERT INTO orders ...');
  await bus.publish(new OrderPlaced({ orderId }), { transaction: client, key: orderId });
  await client.query('COMMIT');
} catch (error) {
  await client.query('ROLLBACK');
  throw error;
} finally {
  client.release();
}
```

The transaction handle is a `pg` `PoolClient`. If you pass `connectionString` instead of `pool`, the store creates and,
on `close()`, ends its own pool. A pool or executor you pass in is never closed by the store. When `bus.stop()` runs past
its deadline, the store destroys the connections it opened itself (its own pool's and the one it listens for
notifications on), so a query stuck on a lock fails at once instead of holding the shutdown; your pool is left as is.

### Other libraries

Each adapter lives in its own entry point, so `@relaybus/postgres` itself never imports an ORM.

| Library                   | Import                                                    | Transaction handle you pass to `publish`                        |
| ------------------------- | --------------------------------------------------------- | --------------------------------------------------------------- |
| Kysely                    | `createKyselyExecutor` from `@relaybus/postgres/kysely`   | `trx` of `db.transaction().execute(trx => ...)`                 |
| Knex                      | `createKnexExecutor` from `@relaybus/postgres/knex`       | `trx` of `knex.transaction(trx => ...)`                         |
| TypeORM                   | `createTypeOrmExecutor` from `@relaybus/postgres/typeorm` | the `EntityManager` of `dataSource.transaction(manager => ...)` |
| Drizzle (`node-postgres`) | `createDrizzleExecutor` from `@relaybus/postgres/drizzle` | `tx` of `db.transaction(tx => ...)`                             |
| Prisma                    | `createPrismaExecutor` from `@relaybus/postgres/prisma`   | `tx` of `prisma.$transaction(async tx => ...)`                  |

```ts
import { createKyselyExecutor } from '@relaybus/postgres/kysely';

const store = new PostgresEventStore({ executor: createKyselyExecutor(db) });
const bus = new RelayBus({ store });
await db.transaction().execute(async (trx) => {
  await trx.insertInto('orders').values(order).execute();
  await bus.publish(new OrderPlaced({ orderId: order.id }), { transaction: trx });
});
```

Use `transactionResolver` (for example from `@nestjs-cls/transactional`) to avoid passing the handle explicitly.
For another client, implement `PostgresExecutor` (`transaction` and `query`; about 20 lines).

**Transaction time budget.** `bus.transaction` passes the bus `transactionTimeout` (default `'5s'`) to the store,
which sets it with `set_config(..., true)` (the `SET LOCAL` scope, gone after the transaction) as
`statement_timeout`. Executors that declare `sessionTimeouts: true` (`PgExecutor` does; it listens for `error` on the
connection while the transaction runs) also get `idle_in_transaction_session_timeout` and, on PostgreSQL 17+,
`transaction_timeout`, so a transaction left idle by a slow external call is ended by the server and its locks are
released. The other adapters keep only `statement_timeout`, because a server-ended session would emit an unhandled
`error` on their checked-out `pg` connection; the bus still rolls back an overrun before the commit. The caller gets a
`TransactionTimeoutError` with the server error as `cause`. `PgExecutor` sends the settings in the round trip of `BEGIN`
(the optional executor method `transactionWithBudget`), so the budget costs no extra round trip; executors without it
send them as the first statement of the transaction.

**Isolation levels.** `bus.transaction(work, { isolationLevel })` opens the transaction at `'read committed'`,
`'repeatable read'` or `'serializable'`, and at the last two reruns `work` after a serialization failure
(SQLSTATE `40001`; see the `@relaybus/nestjs` README). `PgExecutor` sends `BEGIN ISOLATION LEVEL ...` in the same round
trip as the budget settings, so a level costs no statement. The TypeORM adapter uses TypeORM's own `transaction('SERIALIZABLE', ...)` (so the level is set before TypeORM subscribers run). Any other executor gets `SET TRANSACTION ISOLATION LEVEL ...`
as the first statement of the transaction and the budget statement second (PostgreSQL refuses the level once a query ran,
and the budget's `set_config` is a query). The store recognizes `40001` through `pg` (also what Kysely and Knex pass
through), TypeORM's `driverError`, the `cause` of a Drizzle error and Prisma's `P2034`, `meta.code` and driver-adapter
errors. A custom executor implements the optional `transactionWithIsolation` to send the level with its `BEGIN`, and the
optional `isSerializationFailure` for an error shape the store does not know.

Where the budget lives depends on who owns the pool:

- **A pool the store created** (`connectionString`/`poolConfig`): each connection keeps the budget as a session setting.
  The first `bus.transaction` on a connection sets it with `BEGIN`; later ones send nothing extra, so a publish costs
  what it did without a budget. A transaction without a budget (setup, a transactional handler) puts the session
  defaults back in its `BEGIN`. Statements outside a transaction (claims, completions) run under the budget the
  connection last got. With `preparedStatements: false` (a pooler in transaction mode, which would carry session
  settings to other clients) the budget stays transaction-scoped.
- **A pool or executor you pass in**: the budget is transaction-scoped (`SET LOCAL` semantics), set with `BEGIN` by
  `PgExecutor` and by its own statement for the other adapters. Session settings of your pool are never changed.

**Prisma** 5, 6 and 7 are supported (optional peer `@prisma/client` `^5.0.0 || ^6.0.0 || ^7.0.0`). It is
integration-tested with a generated Prisma Client 7.10 (and 6.19 and 5.22 in CI) on the `@prisma/adapter-pg`
driver adapter: the full event store contract, publishing in `prisma.$transaction`, rollback and concurrent
transactions. The adapter is typed structurally, so the package has no Prisma dependency. Prisma interactive
transactions default to a 5 s timeout, so pass `createPrismaExecutor(prisma, { timeout, maxWait })` if handlers run
longer.

Behind PgBouncer in transaction mode, `?pgbouncer=true` on the connection string works. At an isolation level, `createPrismaExecutor` opens the transaction with Prisma's own `$transaction(work, { isolationLevel })` (`'ReadCommitted'`, `'RepeatableRead'` or `'Serializable'`, the type `PrismaIsolationLevel`). Before 1.1.0 it sent `SET TRANSACTION ISOLATION LEVEL`, which failed with SQLSTATE `25001` (Prisma `P2010`) on Prisma 5 and 6 with `?pgbouncer=true`, because their query engine sends `DEALLOCATE ALL` right after `BEGIN`.

If the work of a transaction that relaybus opened caught a statement error, PostgreSQL has aborted it and answers `COMMIT` with `ROLLBACK`. The store throws a `TransactionRolledBackError` (`RELAYBUS_TRANSACTION_ROLLED_BACK`) instead of reporting success. `PgExecutor` reads the result of `COMMIT`; the other executors, Prisma included, run one `SELECT 1` at the end of each transaction relaybus opens, unless they declare `verifiesCommit: true`. A transaction your application opens itself is not checked.

**Give an ORM store the `pg` pool too.** ORMs send raw statements unprepared and offer no connection to `LISTEN` on.
Pass the `pg` pool your ORM's driver uses as `pool` next to `executor`: the statements the store sends outside your
transactions (the dispatcher's claims, completions and renewals) then run on it as prepared statements, and the
store listens for wake-ups, so an event published in your ORM transaction is dispatched right after that
transaction commits. Your transactions still go through the ORM, and the store never closes the pool.

```ts
const pool = new Pool({ connectionString });
const prisma = new PrismaClient({ adapter: new PrismaPg(pool) });
const store = new PostgresEventStore({ executor: createPrismaExecutor(prisma), pool });
```

## Options

| Option                                   | Default               | Meaning                                                                                                            |
| ---------------------------------------- | --------------------- | ------------------------------------------------------------------------------------------------------------------ |
| `pool` / `connectionString` / `executor` | required, exactly one | How to reach the database. With `executor`, `pool` may be given too (see above).                                   |
| `poolConfig`                             | none                  | Extra `pg` pool settings when `connectionString` is used.                                                          |
| `schema`                                 | `'public'`            | Schema of the tables. Created by `setup()` when it is not `public`.                                                |
| `tablePrefix`                            | `'relaybus_'`         | Tables are `<prefix>events`, `<prefix>deliveries`, `<prefix>key_sequences`, `<prefix>lanes`.                       |
| `completionHistory`                      | `false`               | Keep an append-only record of completed deliveries (`<prefix>completed_deliveries`). Same value in every process.  |
| `purgeBatchSize`                         | `1000`                | Deliveries deleted per transaction by `purge`.                                                                     |
| `logger`                                 | `console`             | Receives idle-connection errors of a pool the store created itself.                                                |
| `preparedStatements`                     | `true`                | Prepare the statements the store repeats once per connection. `false` behind PgBouncer < 1.21 in transaction mode. |
| `wakeUp`                                 | `'notify'`            | `'notify'`: coalesced `NOTIFY` + `LISTEN` wake other processes. `'poll'`: no notifications, other processes poll.  |
| `laneScope`                              | `'default'`           | Lanes of the service when several services share the tables; see [Lane scopes](#lane-scopes).                      |

**Pool errors.** A pool created from `connectionString` gets an `error` listener that logs through `logger`
(`[PostgresEventStore](connect) Idle connection failed ...`); `pg` then replaces the dead connection, so a failover
or `pg_terminate_backend` of an idle connection does not crash the process. A `pool` you pass in is yours: attach
`pool.on('error', ...)` to it yourself, because without a listener `pg` re-throws the error as an uncaught exception.

`schema` and `tablePrefix` are validated (`[a-z_][a-z0-9_]*`, names at most 63 characters) before they are placed in SQL;
anything else throws `ConfigurationError`.

## Schema and migrations

`setup()` (called by `bus.start()`) creates everything with `IF NOT EXISTS` inside a transaction guarded by
`pg_advisory_xact_lock`, so any number of processes can start at once. The lock key is derived from the schema name, so
stores with different table prefixes in one schema (which race on `CREATE SCHEMA IF NOT EXISTS`) are serialized too. To own the schema yourself, set
`setupStore: false` and put the DDL into your migration tool:

```ts
import { createPostgresSchemaSql, createPostgresSchemaStatements } from '@relaybus/postgres';

const migration = createPostgresSchemaSql({ schema: 'app', tablePrefix: 'bus_' });
```

| Table                  | Purpose                                                                                                                                                                                                                                                                          |
| ---------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `events`               | One row per event: `id` (**text**, so any caller id works), `type`, `source`, `key`, `sequence`, `payload json`, `headers json`, correlation and causation ids, `occurred_at`, `created_at`, and `handlers`, the handlers that ever got a delivery (it outlives the deliveries). |
| `deliveries`           | One row per (event, handler) that is not finished: `lane`, `status` (`pending` or `dead`), `attempts`, `available_at`, `last_error jsonb`, key and sequence copied from the event, timestamps. `unique (event_id, handler)`, foreign key to events with `ON DELETE CASCADE`.     |
| `lanes`                | 256 rows, one per lane: `epoch` (the fencing token), `lease_owner`, `lease_expires_at` and `in_flight` (ids of the deliveries the owner claimed). `fillfactor = 50` and no secondary index, so its updates are heap-only (HOT).                                                  |
| `event_completions`    | One row per event that had a delivery complete, with the time of its last completion. Retention of completed work (`retention.completed`) is measured from it, however old the event is; events that never had a delivery complete are measured from their creation.             |
| `key_sequences`        | One counter row per ordering key.                                                                                                                                                                                                                                                |
| `completed_deliveries` | Only with `completionHistory`: one insert-only row per completed delivery.                                                                                                                                                                                                       |

A delivery row is inserted once and deleted once when it completes. Claiming, renewing a lease and completing never
update it: they update the lane row (claim, renewal) or delete the delivery (completion), so the indexed columns of a
delivery are written exactly once, at publish. Indexes on `deliveries`: `(lane, available_at, id) WHERE status = 'pending'`
(claim and statistics), `(lane, handler, key, sequence) WHERE key IS NOT NULL AND status = 'pending'` (ordering check
and the blocked-key claim), the unique `(event_id, handler)`, `(lane, updated_at, id) WHERE status = 'dead'` (purging
a store's own dead deliveries without reading other scopes'), and a partial index for purging completed ones left by
0.1.0; on `events`, `(created_at, id)` for the purge sweep. `listDeliveries` has no index of its
own: it orders by `created_at`, so on a large `deliveries` table combine it with `status`/`handler`, which keeps the scan
to the dead or pending rows, or add the index you need. `deliveries.id` uses the `C` collation so id tie-breaks are the
same on every database. The tables are created with aggressive autovacuum settings
(`autovacuum_vacuum_scale_factor = 0.02`): deleted deliveries leave dead tuples that autovacuum reclaims.

## Several services, one outbox

Services that use one database share one set of tables: there is no table per service, per flow or per event type.
Give every service its own `laneScope` (for example `laneScope: 'orders'`). Each scope gets 256 lanes of its own, its
deliveries go only to those lanes and its workers lease only those lanes, so a backlog, a slow handler or a failing
handler of one service never holds the lanes of another. Retries, dead letters and per-key order are per handler, so
handler ids must be unique across the services that share the tables (prefix them with the service, as in
`orders.send-confirmation`). See [Lane scopes](#lane-scopes) for the rules.

```ts
new PostgresEventStore({ pool, laneScope: 'orders' });
```

`statistics()`, `listDeliveries`, `requeue` and `purge` of a store see only its own lanes, so one service never counts,
lists, requeues or deletes another's deliveries, and a worker with nothing due reads only the lanes of its scope that
hold pending deliveries. The services still share the tables' indexes, vacuum and notifications, and the completion
history and the events, which carry no lane: the shortest `retention.completed` of the services sharing the tables
bounds both. A service on another database gets its own tables there by itself.

### Moving a service to other tables

`schema` and `tablePrefix` put the tables elsewhere. You do not need them to keep services apart; use them only when a
service must leave the shared tables, for example when it moves to another database.

A service that already runs on shared tables moves out in three steps, with no downtime:

1. Create the service's tables (`setup()` of the new version does it, or run `createPostgresSchemaSql({ schema })`).
2. Deploy the service with its own `schema`. From then on it publishes to and dispatches from its own tables; the old
   processes keep dispatching the shared tables until they stop.
3. Once the old processes are gone, move what they left behind, the pending and dead deliveries of the service's
   handlers, with their events and key sequences. Run it again whenever you like: it runs in one transaction and a
   second run moves only what is left.

```ts
import { createPostgresMoveSql } from '@relaybus/postgres';

const sql = createPostgresMoveSql({
  from: {}, // the shared tables: "public".relaybus_*
  to: { schema: 'orders_outbox' },
  handlers: ['orders.send-confirmation', 'orders.reserve-stock'], // every handler id of the service
});
await pool.query(sql); // one query, one transaction; the last result has removed_deliveries, moved_deliveries, ...
```

Or save it to a file and run `psql --single-transaction -f move.sql`. The script first locks the shared `lanes` table,
so every worker on the shared tables waits to claim or complete until it commits, and the new tables' events, so
publishing to them waits too; run it when a pause of that length is fine. It skips a delivery that a live lease holds
in flight, and the deliveries of its key behind it; a delivery whose lease expired in flight moves with that attempt
counted. Each moved delivery gets the lane of its key in the new tables, and the key's sequence continues there. A delivery whose handler the new tables already
list for its event (a duplicate from the rolling deploy) is deleted, not copied. Deliveries of other handlers,
completed history and the events stay in the shared tables; `purge` deletes events nothing references. Per-key order holds across the move when no process
publishes a key to both sets of tables at once; a rolling deploy publishes to both for its duration, so for handlers
that need strict per-key order, stop the old version, move, then start the new one.

## Lane scopes

Services that share one set of tables (one `tablePrefix`) also share its 256 lanes: a worker that leases a lane holds
every delivery of it, so a busy service can hold lanes that another service's deliveries hash to, and that service
waits until the lease ends. `laneScope` gives a service lanes of its own. The default scope `'default'` keeps lanes
0-255, exactly as before. Any other scope (1-63 characters of `a-z`, `0-9`, `_ . : -`, starting with a letter or digit)
gets a block of 256 lanes of its own, allocated once on first use, after the highest lane in use, under an advisory
lock, so concurrent processes agree on one block. Up to 127 scopes fit next to the default one. Deliveries a scoped
store writes go to its block, and its workers lease lanes of its block only, so services of different scopes never wait
for each other's leases.

- Every process of a service uses the same `laneScope`.
- A scoped store also claims from the default lanes, but only deliveries of its own handlers, so deliveries the service
  wrote before it moved to its scope still run. Every delivery a scoped store writes goes to its block. Per-key order
  holds across the move for the scoped workers: a keyed delivery waits while a delivery of the same handler and key in
  the matching lane of the other side (default lane or block) is pending with a lower sequence or is running. A worker of
  the default scope (or of 1.1.0 and older) looks at the default lanes only, so while such workers still claim the
  service's handlers (a rolling restart that sets the scope), order across the two lanes of a key is not guaranteed:
  when your handlers need it, give the scope to a new service from its start, or change it in one step (stop, then
  start). Moving back to `'default'` does not drain the block: drain it first (no pending
  deliveries of the service), then switch. While leftovers of the move remain, the scoped workers may hold the default
  lanes they are in, as any worker would.
- A dead delivery of the default lanes that is requeued while a later delivery of its key is due in the block can run
  next to it when two workers claim those two lanes at the same moment: requeue such leftovers once the block has no
  pending deliveries of their key.
- Allocating the block takes a connection of its own (it runs under an advisory lock in its own transaction). With a
  pool of one connection, call `setup()` (or allocate the block beforehand, see below) before publishing inside a
  transaction. Once the block exists, a publish inside a transaction looks it up in that transaction.
- `statistics()`, `listDeliveries`, `requeue` and `purge` cover the store's own lanes: the block of a scoped store,
  lanes 0-255 of the default scope. Dead letters a service left in the default lanes before the move are listed and
  requeued through a store of the default scope. The completion history, orphaned events and notifications stay
  table-wide.
- Roll out in two steps: first run 1.2.0 or newer in every process with the default scope (1.1.0 and older scan all
  lanes and reject lease tokens of lanes above 255), then set `laneScope`.

`setup()` prepares the lane table for scopes. With `setupStore: false`, have the database owner run the upgrade below
once (change the schema and prefix to yours). It is additive and online-safe: existing lanes and deliveries stay as
they are (every existing lane is in the default scope), processes of earlier versions keep working next to it, and the
lane table is locked only for the instant the column is added. It needs no `GRANT`, `ALTER ... OWNER` or `SET ROLE`.
A store with the default scope does not need it.

```sql
SET lock_timeout = '5s'; -- run again if it times out

ALTER TABLE "public"."relaybus_lanes" ADD COLUMN IF NOT EXISTS scope text NOT NULL DEFAULT 'default';

DO $relaybus_lane_scopes$
DECLARE
  lane_check text;
BEGIN
  FOR lane_check IN
    SELECT conname FROM pg_constraint
    WHERE conrelid = to_regclass('"public"."relaybus_lanes"') AND contype = 'c'
      AND pg_get_constraintdef(oid) LIKE '%< 256%'
  LOOP
    EXECUTE format('ALTER TABLE "public"."relaybus_lanes" DROP CONSTRAINT %I', lane_check);
  END LOOP;
END
$relaybus_lane_scopes$;
```

A store whose role may not insert into the lane table can use a block the owner allocated beforehand:

```sql
INSERT INTO "public"."relaybus_lanes" (lane, scope)
SELECT (start.first + block_lane)::smallint, 'orders'
FROM (SELECT GREATEST(max(lane)::int + 1, 256) AS first FROM "public"."relaybus_lanes") AS start
CROSS JOIN generate_series(0, 255) AS block_lane
WHERE NOT EXISTS (SELECT 1 FROM "public"."relaybus_lanes" WHERE scope = 'orders');
```

Since 1.3.1 the dead-letter index starts with the lane, so a store purges its own dead letters without reading other
scopes'. `setup()` drops the old `deliveries_dead_idx` and then builds `deliveries_dead_lane_idx`, each in a transaction of its
own; the build blocks writes to `deliveries` while it runs, and rebuilds the index when a failed concurrent build left
it invalid. 1.3.0 instances see the upgraded schema as current and keep running. On a large table swap the indexes beforehand
without blocking, and `setup()` finds nothing left to do:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS "relaybus_deliveries_dead_lane_idx"
  ON "public"."relaybus_deliveries" (lane, updated_at, id) WHERE status = 'dead';
DROP INDEX CONCURRENTLY IF EXISTS "public"."relaybus_deliveries_dead_idx";
```

## Upgrading from 0.1.0

The step-by-step guide, including `completionHistory` and PgBouncer settings, is [Upgrading from 0.1 to 0.2](https://berkcansavur.github.io/relaybus/upgrading).

`setup()` upgrades a 0.1.0 schema in place, in one transaction under the same advisory lock, and is safe to run again:
it adds `lane` to every delivery (hash of the key, or of the event id) and `handlers` to every event (from the
existing deliveries), turns `processing` deliveries into `pending` (their attempt stays counted, as a lost lease would
count it), drops the per-delivery lease columns and the indexes that no longer exist, and creates the lane table.
Deliveries that were `completed` stay as `completed` rows until `retention.completed` purges them (or forever with
`retention: { completed: false }`). **Stop every 0.1.0 worker before running it** (they cannot use the new tables), and
expect the one-off rewrite of `deliveries` (an `UPDATE` of every row plus `SET NOT NULL`) to take time proportional to
its size; purge old completed rows first to shorten it. If you apply `createPostgresSchemaSql()` with your own migration
tool, run it as one transaction with the workers stopped. Running 0.1.0 and the new version together is not supported.

## Guarantees

- **Atomic publish.** Events and deliveries are inserted in your transaction; roll back and nothing exists.
- **Per-key order.** On append, a key's counter row in `key_sequences` is upserted
  (`INSERT ... ON CONFLICT (key) DO UPDATE SET sequence = sequence + n`). That row lock is held until the publishing
  transaction ends, so two transactions publishing the same key are serialized and the sequence order equals the commit
  order. Within one `append` (one `publishAll`) keys are locked in sorted order and events and deliveries are inserted in
  primary-key order, so concurrent single calls cannot deadlock each other. Claiming hands out a keyed delivery only when no earlier (same handler and key) delivery
  is pending or processing, so one key is processed one event at a time, in order. A retrying or leased head blocks its
  successors; a dead-lettered head releases them. A `limit` of zero or less claims nothing.
- **Lane leases.** Every delivery belongs to one of 256 lanes: a hash of its ordering key, or of its event id when it
  has none, so all deliveries of a key share a lane. Workers lease lanes, not rows. A claim runs in one short
  transaction: it locks the lane rows this worker already holds, takes free lanes that have due work (four, then eight,
  ... lanes at a time, so a worker holds only as many lanes as its batch needs, oldest due delivery first), reads the due
  deliveries of those lanes and writes **one** lane row per lane to record the batch (`in_flight`). It writes no delivery
  row and takes no row lock on one: exclusivity comes from the lease. A lane taken from another worker gets a new
  `epoch`; lanes that yielded nothing are handed back at once. While a lane lease is live, other workers do not see the
  pending deliveries of that lane. The lease is renewed with the running deliveries (`extendLease` updates the lane
  row) and handed back at graceful shutdown (`relinquish`).
- **Per-key order under lanes.** A keyed delivery is claimed only when no earlier delivery of its handler and key is
  pending (a running one is still a pending row) and none of its handler and key is in flight, and the lane belongs to
  one worker, so a key is processed one event at a time, in order. A retrying or running head blocks its successors; a
  dead-lettered head releases them. Claiming first looks at the 256 earliest due deliveries of the lanes it holds
  (cheap); only when those are mostly followers of blocked keys and fewer than `limit` were picked does a second
  statement find the head of every key with `DISTINCT ON (handler, key)`. The stress test in
  `test/claim-concurrency.integration.test.ts` runs 12 claimers on 3 pools against 30 keys and fails if a key is ever in
  flight twice or out of order.
- **Fenced.** A lease token is `<lane>:<epoch>:<claims>`, where `claims` counts how many claims of that delivery ended before this one (every `reschedule`, `release`, `bury` and takeover bumps it), so a lease of an older attempt never matches a newer claim even when the same worker re-claims the delivery in the same lane epoch. `complete`, `completeMany`, `reschedule`, `bury`, `release` and
  `extendLease` apply only while the lane still has that epoch and lists the delivery as in flight; a worker that lost
  its lane changes nothing. Completion takes a `FOR KEY SHARE` lock on the lane row until the transaction ends, so a takeover
  (which locks the row `FOR UPDATE`) and a transactional handler's completion cannot both succeed: the handler's writes
  and the deletion of its delivery commit together, or the takeover redelivers it.
- **Attempts survive crashes.** An attempt is recorded when it ends: a failure adds one to `attempts` (`reschedule`,
  `bury`), a graceful `release` adds nothing, and a lane that is taken over charges one attempt to every delivery its
  previous holder still had in flight. A worker that dies on a poison message therefore still runs it into the retry
  limit and the dead-letter table.
- **No double run after completion.** An event lists every handler it ever had a delivery for, so republishing an
  event id (or a broker redelivering it) creates deliveries only for handlers that never had one, even though completed
  deliveries are deleted. This holds while the event row exists (`retention.completed`).
- **App clock.** Every timestamp is the `now` the caller passes, never the database clock.
- **Driver independent reads.** Timestamps and JSON are read as text and parsed by the store, so custom `pg` type
  parsers (or Drizzle's) cannot change results.

## Operations

- **Isolation.** Claiming runs as a short transaction and relies on `READ COMMITTED` (the PostgreSQL default). Do
  not change `default_transaction_isolation` for the relaybus pool. Your own publishing transaction may use a stricter
  level, but under `REPEATABLE READ` or `SERIALIZABLE` PostgreSQL can abort it with `40001` (serialization failure);
  retry the whole transaction.
- **Deadlocks.** Publishing a keyed event locks that key's counter row until your transaction ends. Two transactions
  that append keys in opposite order across **several** `append`/`publish` calls (A then B in one, B then A in the
  other) can deadlock; PostgreSQL aborts one with `40P01`. The aborted transaction rolls back completely, nothing is
  lost or half-written, and the caller should retry it. Publishing all keys of a transaction in one `publishAll` call
  avoids the problem because the store locks them in sorted order.
- **Retention.** Completed deliveries are deleted when they complete, so `purge` has two jobs: it deletes dead
  (`updated_at < cutoff`) deliveries, completion records (`completionHistory`) and `completed` rows left by 0.1.0 in
  batches of `purgeBatchSize`, each batch in its own short transaction with `SKIP LOCKED`, and it deletes the events left
  without deliveries or records, including events created before the earliest cutoff you passed that never had one (a publish
  whose delivery was purged in the same instant, or an event with no subscriber). Configure it through the bus `retention` option (`retention.completed` is therefore the horizon of event deduplication and of the events' storage). Delete rows through `purge` only; events are
  removed by cascade or by purge, never by hand while publishers are active.
- **Deduplication horizon.** An event remembers its handlers only as long as the event row exists. Once `purge` deletes
  the event (older than `retention.completed` and without deliveries), a broker redelivery or publish retry with the same
  id is a new event and runs its handlers again; keep `retention.completed` longer than any redelivery window.
- **Lock duration.** A publisher holds its key's counter row until commit. Keep transactions that publish keyed events
  short; unkeyed events take no such lock.
- **Key counters.** `key_sequences` keeps one row per key ever published and rows are never deleted; the table grows
  with the number of distinct keys (a bigint counter each). Pick keys with bounded cardinality, or prune counters of keys
  you know are retired once nothing for them is pending.
- **Stored JSON.** Payloads and headers are stored as `json`, the text the producer serialized: an event read back
  serializes byte for byte as it was published, key order included. (Before 0.4.1 they were `jsonb`, which re-orders
  object keys; `setup()` converts the columns, and rows stored before the upgrade keep the order `jsonb` gave them. See
  [Upgrading](https://berkcansavur.github.io/relaybus/upgrading).) A string containing `\u0000` (NUL) or a lone UTF-16
  surrogate cannot be stored: `publish` and `receive` throw `EventValidationError`, which is never retried (a transport
  dead-letters such a message). Strip or encode the text before publishing. The
  error comes before any SQL, so it does not abort the transaction: a transaction that catches it commits without the
  event. In a recorded handler error such text becomes U+FFFD.
- **Sequence gaps.** Republishing an existing event id consumes a sequence number. Gaps are normal; only order matters.
- **Vacuum.** Completing a delivery deletes its row, which leaves a dead tuple until autovacuum runs. The tables are
  created with `autovacuum_vacuum_scale_factor = 0.02`; for sustained throughput above a few thousand deliveries per
  second also lower `autovacuum_vacuum_cost_delay` for this table (or run a periodic `VACUUM`), and watch
  `pg_stat_user_tables.n_dead_tup`. The lane table is vacuumed by HOT pruning alone.
- **Lost answers and stale reads.** A claim is one statement. If the connection fails after the database recorded the
  batch but before the answer arrived, the store gives back every delivery of its own lanes that it never handed out (it remembers what it
  handed out until the dispatcher settled it). A claim that waited for a lane lock re-runs itself when the lane changed meanwhile, so it
  never claims from a snapshot older than the lane it got. The dispatcher retries a completion, reschedule, bury or release that the store
  did not answer until it lands or the lease is gone, so a delivery cannot stay in flight under a lane that other deliveries keep renewing.
- **Lane exclusivity.** While a worker holds a lane under a live lease, other workers do not see its pending
  deliveries, even when they sit idle. A worker that dies delays its lanes by at most the lease duration
  (`dispatcher.leaseDuration`); a worker that stops gracefully gives them back immediately. Lanes are chosen
  per claim, so a busy backlog spreads over workers; a few hot keys live in few lanes and run on few workers by
  design (they are ordered).
- **Round trips.** A claim is normally one statement: it claims from the lanes the worker holds and takes free lanes in
  the same statement. Only taking over a lane whose previous holder died with deliveries running (their lost attempts
  are charged first) continues in a short transaction. Publishing new events is one statement per `append`, whatever
  the batch size; adding a handler to an event that already exists costs two more.
- **Wake-ups.** With `wakeUp: 'notify'` (the default) a publish that inserted a delivery due now notifies the
  dispatchers (none for delayed deliveries; PostgreSQL merges repeats within a transaction and drops them on
  rollback). A store sends at most one notification per 10 ms from its publishing statements; publishes in between
  leave one trailing notification that the store sends after their commit, so concurrent publishers do not queue
  behind PostgreSQL's notification lock. A dispatcher on a store built from `pool` or `connectionString` listens on
  that channel (`<schema>.<prefix>deliveries`, hashed when longer than 63 characters) on one connection of its own,
  opened with the pool's settings outside the pool, so an event published by any process runs within milliseconds
  instead of at the next poll. A lost listening connection is replaced after a second; polling remains the safety
  net, so a missed notification only costs latency. The notification of a publish in your own transaction is sent
  by PostgreSQL at its commit, however late that is, so the handler starts within milliseconds of the commit
  (`wake-after-commit.integration.test.ts`). A store built on an `executor` listens only when it is given `pool`
  as well; without it, it relies on polling and on the wake-ups of its own process after a publish (see
  `bus.wake()`). `wakeUp: 'poll'` sends and listens for nothing.
- **Prepared statements.** With `preparedStatements: true` (the default) the publish, claim, completion and renewal
  statements are named prepared statements: each connection parses and plans them once. Only `PgExecutor` (the
  default `pool` / `connectionString` path, and the `pool` given next to an `executor`) prepares; the library
  adapters send the statements of your transactions unprepared (a dispatch batch on an ORM store parses 2 statements
  without `pool`, 0 with it: `perf-design-orm-executors.integration.test.ts`). See
  `docs/performance/publish-path.md` for what that saves.
- **Pooling.** Claim, complete, extend and purge need a free connection besides your transactions; size the pool for
  `dispatcher.concurrency` plus publishers; the listening connection comes on top of the pool's `max`. Listening and
  prepared statements need a session: with PgBouncer in transaction pooling use `wakeUp: 'poll'`, and
  `preparedStatements: false` unless PgBouncer is 1.21 or newer with `max_prepared_statements` above 0.
- **Handlers added later.** A delivery added to an old event (new handler, republish with the same id) keeps the
  event's position in its key; if later events of that handler already finished, it runs after them.
- **Listing completed deliveries.** Without `completionHistory`, `listDeliveries({ status: 'completed' })` is empty and
  `statistics().completed` is 0 (rows left by 0.1.0 excepted). With it, every completion also inserts one row into
  `completed_deliveries` (one more heap and index write per delivery); use it for audits, not for throughput.

## Troubleshooting

- `relation "relaybus_events" does not exist`: `setup()` did not run; start the bus with `setupStore: true` or apply
  `createPostgresSchemaSql()`.
- `permission denied for schema`: the role needs `CREATE` on the schema for `setup()`; with `setupStore: false` it needs
  only DML rights.
- `EventValidationError` (`contains a NUL character or a lone UTF-16 surrogate`): PostgreSQL cannot store the text.
- Foreign key error on append: the only known cause is republishing an event id in the same instant its last delivery
  is purged. The publishing transaction rolls back and can simply be retried.
- A key looks stuck: a pending or processing head blocks it. Inspect `listDeliveries({ status: 'processing' })` and
  `requeue` dead heads; expired lane leases are taken over automatically.
- Deliveries wait although workers are idle: another worker holds their lane under a live lease (look at
  `<prefix>lanes.lease_owner` and `lease_expires_at`); it is released when that worker finishes, stops, or the lease expires.
- `deadlock detected` (`40P01`) or `could not serialize access` (`40001`) while publishing: see Deadlocks and
  Isolation under Operations; retry the transaction.

## Testing

Integration tests use Testcontainers against `postgres:17-alpine` and `postgres:13-alpine` (override with
`RELAYBUS_POSTGRES_IMAGES`). Every adapter (Kysely, Knex, TypeORM, Drizzle, Prisma with and without `pool`) runs the
full `@relaybus/testing` event store contract plus transaction tests against the real database.

## When to use @relaybus/postgres, and when not to

Use it when your data lives in PostgreSQL 13 or newer and events must commit or roll back with it. It is not for MySQL or MongoDB (see `@relaybus/mongodb` for MongoDB).

Documentation: <https://berkcansavur.github.io/relaybus/packages/postgres>

### relaybus vs alternatives

<!-- relaybus:snippet:comparison -->

|                                                                      | What it is                                                                                                                                                | Survives a restart                | Written in your database transaction                                      | Choose it when                                                                                                       |
| -------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------- | ------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| **relaybus**                                                         | Event bus built on the transactional outbox: PostgreSQL and MongoDB stores, Kafka and RabbitMQ transports, per-handler deliveries                         | Yes, events live in your database | Yes                                                                       | Events must never be lost or phantom, and handlers need retries, dead letters and ordering keys                      |
| [`@nestjs/event-emitter`](https://docs.nestjs.com/techniques/events) | In-process event emitter built on `eventemitter2`                                                                                                         | No persistence is documented      | No                                                                        | Simple in-process notifications where losing an event on restart is acceptable                                       |
| [`@nestjs/cqrs`](https://docs.nestjs.com/recipes/cqrs)               | CommandBus, QueryBus, EventBus and sagas; the docs say sagas and event handlers run in memory                                                             | No built-in persistence           | No                                                                        | You want CQRS structure; it can sit on top of an outbox                                                              |
| [`@nestjs/outbox`](https://github.com/nestjs/outbox)                 | Transactional outbox module from the NestJS organisation: PostgreSQL, MySQL and in-memory stores, relay with leases and retries, dead-letter table, inbox | Yes with the database stores      | Yes                                                                       | You need MySQL, or a NestJS-organisation module; compare features with relaybus before choosing                      |
| [BullMQ](https://docs.bullmq.io/)                                    | Job queue on Redis with retries, delayed jobs and flows; at-least-once in the worst case                                                                  | Yes, in Redis                     | No, jobs are stored in Redis and cannot join a SQL or MongoDB transaction | Your stack is Redis-based and background jobs matter more than event atomicity                                       |
| [pg-boss](https://github.com/timgit/pg-boss)                         | Job queue on PostgreSQL using `SKIP LOCKED`, with retries, dead letter queues, scheduling and pub/sub; jobs can be created in your own transaction        | Yes, in PostgreSQL                | Yes, through its database adapters                                        | You want a PostgreSQL job queue with scheduling; relaybus is an event bus with per-handler deliveries and transports |
| Kafka client directly                                                | A distributed log; the idempotent producer and transactions give exactly-once within Kafka                                                                | Yes, in Kafka                     | No, producing to Kafka is a second write                                  | You consume and produce only inside Kafka; add an outbox when a database write must be announced                     |

This table summarises the vendors' own documentation as of October 2026; check their docs for current details.
Full comparison and sources: <https://berkcansavur.github.io/relaybus/comparison>.

<!-- relaybus:end -->
