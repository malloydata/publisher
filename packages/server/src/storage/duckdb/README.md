# storage/duckdb

## Purpose

Two things share this directory:

- **The embedded store.** `DuckDBConnection` opens `publisher.db` and is one of
  the two `CatalogDriver` implementations. The other is the Postgres catalog in
  [`postgres/`](../postgres/README.md).
- **The repositories.** One class per table, each written against
  `CatalogDriver`, so the same code serves a DuckDB or a Postgres catalog
  despite the directory's name. `createDuckDBRepository` assembles them into
  the `ResourceRepository` declared in
  [`../DatabaseInterface.ts`](../DatabaseInterface.ts).

It also holds the schema entry point (`initializeSchema`), the shape check
helpers, the run lease and the run-history cache.

It does not decide when a publish, run or environment change happens; the
callers in `service/` do. The migrations themselves are in
[`migrations/`](../migrations/README.md). The retrieval tables in
`publisher.db` are read and written by `retrieval/`, not here.

## Interface

- [`DuckDBConnection.ts`](DuckDBConnection.ts): `DuckDBConnection` (open,
  `run`/`all`/`get`, `transaction`, `close`), `TransactionQueries`,
  `isUniqueViolation`, `StoreCloseIncompleteError`. Built by
  `StorageManager`. `retrieval/` uses it (through
  `StorageManager.getDuckDbConnection()`) for its own tables;
  `service/environment/`, `service/server_root/` and `service/versions/`
  import `TransactionQueries`.
- [`DuckDBRepository.ts`](DuckDBRepository.ts): `createDuckDBRepository(db,
lease?)`, the `ResourceRepository`. Called by `StorageManager` and the test
  helpers.
- [`schema.ts`](schema.ts): `initializeSchema(db, force)` (called by
  `StorageManager` on each catalog), `RETRIEVAL_CACHE_TABLES`,
  `deleteUnconfiguredRetrievalRows` (called by
  `service/server_root/environment_store.ts` after `--init`), and table
  builders for specs.
- [`run_lease.ts`](run_lease.ts): `RunLeasePolicy`, `createRunLeasePolicy`,
  `LEASE_RENEW_INTERVAL_MS`, `LEASE_VALIDITY_MS`, `isAbandonedAtOpen`,
  `trackedRunIds`. Used by `StorageManager` and
  `service/materialization/run/run_lifecycle.ts`.
- [`MaterializationRepository.ts`](MaterializationRepository.ts):
  `DuplicateActiveMaterializationError`, which
  `service/materialization/run/materialization_service.ts` translates into a
  conflict.
- Used only inside `storage/`: the entity repositories,
  [`environment_change.ts`](environment_change.ts), [`rows.ts`](rows.ts) and
  [`schema_shape.ts`](schema_shape.ts) (also used by
  [`postgres/`](../postgres/README.md)).

## Domain model

It owns no record types; they are in [`records/`](../records/README.md) and
[`../DatabaseInterface.ts`](../DatabaseInterface.ts). Each repository owns the
SQL for its tables:

| Repository                                                              | Tables                                      |
| ----------------------------------------------------------------------- | ------------------------------------------- |
| [`EnvironmentRepository`](EnvironmentRepository.ts)                     | `environments`                              |
| [`PackageRepository`](PackageRepository.ts)                             | `packages`                                  |
| [`VersionRepository`](VersionRepository.ts)                             | `versions` (and the `latest` on `packages`) |
| [`VersionContractRepository`](VersionContractRepository.ts)             | `version_contracts`                         |
| [`ConnectionRepository`](ConnectionRepository.ts)                       | `connections`                               |
| [`StorageDestinationRepository`](StorageDestinationRepository.ts)       | `storage_destinations`                      |
| [`SyncRepository`](SyncRepository.ts)                                   | `syncs`                                     |
| [`MaterializationRepository`](MaterializationRepository.ts)             | `materializations` (runs)                   |
| [`MaterializationTargetRepository`](MaterializationTargetRepository.ts) | `materialization_targets`                   |

A run moves `PENDING` → `MANIFEST_ROWS_READY` → `MANIFEST_FILE_READY`, or ends
`FAILED` or `CANCELLED`. Only one active run per (environment, package) is
allowed; a losing insert throws `DuplicateActiveMaterializationError`.

A **run lease** names its owner as `<hostname>:<pid>:<bootId>`. It is renewed
every 30 s and valid for 2 minutes. At open, a run owned by any other process
or boot, or with no lease, is abandoned and is failed by the open sweep.

## Architecture

- **`DuckDBConnection`** wraps `@duckdb/node-api` directly, not Malloy's DuckDB
  connection: it keeps one handle open for the server's life and runs
  parameterized statements. Statements run one at a time behind a `storeConn`
  lock. It applies the configured DuckDB `threads`, `memory_limit` and
  `temp_directory` when it opens the instance. After a fatal DuckDB error it
  replaces the instance. A close that cannot checkpoint reports
  `StoreCloseIncompleteError`; the `.wal` is replayed on the next open.
- **`createDuckDBRepository`** builds one of each repository over a driver and
  delegates each method to the repository that owns the table. Deletes that
  cascade across tables are written there.
- **Transactions.** Multi-table writes run in `db.transaction`. Examples:
  `VersionRepository.commitPublish` (the version row and the `latest` move,
  and when asked the package row and the version's contract, in one
  transaction), and `applyEnvironmentChange` in
  [`environment_change.ts`](environment_change.ts) (an environment request's
  description, connections, destinations and syncs). A row whose settings are
  unchanged is left alone, and a name is never deleted and inserted again in one
  transaction.
- **Caching.** [`RunHistoryCache.ts`](RunHistoryCache.ts) keeps each
  (environment, package) run history, bounded to 64 slots and 2,000 runs. A
  write invalidates its slot or all slots; a read that started before the
  write is never kept.
- **Schema.** `initializeSchema` runs the migration runner; with `force`
  (`--init`) it first drops every table except the retrieval caches.
  [`schema_shape.ts`](schema_shape.ts) reads and compares shapes for the
  runner's shape check.
- **Helpers.** [`rows.ts`](rows.ts): new ids, row timestamps and revisions,
  and `updateRow`, which writes only the defined columns.
- **Imports in:** `../catalog_driver`, `../catalog_shape`,
  `../DatabaseInterface`, `../revision`, `../secrets`, `../migrations/runner`
  and four retrieval migrations (for the spec table builders); `config`,
  `logger`, `errors`, `error_code`, `liveness`, `duckdb_fatal`, `boot_id`,
  `service/locks`, `service/address/digest`,
  `service/materialization/domain/types`; `@duckdb/node-api`.
- **Imported by:** `storage/` (`StorageManager`), `retrieval/`,
  `service/environment/`, `service/materialization/run/`,
  `service/server_root/`, `service/versions/`, and the test helpers.
- **Specs:** one per repository and behaviour (`VersionRepository.spec.ts`,
  `MaterializationRepository.spec.ts`, `transactional_deletes.spec.ts`,
  `schema_column_reconcile.spec.ts`, `legacy_schema_migration.spec.ts`, …).

## Where to start reading

1. [`DuckDBRepository.ts`](DuckDBRepository.ts): how the repositories become
   one interface.
2. [`DuckDBConnection.ts`](DuckDBConnection.ts): the embedded driver.
3. [`VersionRepository.ts`](VersionRepository.ts): the largest repository, and
   the publish transaction.
4. [`MaterializationRepository.ts`](MaterializationRepository.ts) with
   [`run_lease.ts`](run_lease.ts): runs and their leases.
