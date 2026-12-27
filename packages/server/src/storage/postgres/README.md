# storage/postgres

## Purpose

The store's catalog on a Postgres server, used when `store.backend=postgres`
and `store.postgresUrl` are set. `PostgresCatalogDriver` implements the same
`CatalogDriver` as the embedded `publisher.db`, so the repositories in
[`duckdb/`](../duckdb/) and the migration runner in
[`migrations/`](../migrations/README.md) run on it unchanged. What the
operator needs to know (a schema of its own, the role, TLS, one process per
store) is in
[local-state.md, "A catalog on Postgres"](../../../../../docs/local-state.md#a-catalog-on-postgres).

It does not choose the backend or retry an unreachable server at boot;
[`StorageManager`](../StorageManager.ts) does both. It holds no SQL of the
repositories; that is in [`duckdb/`](../duckdb/). Warehouse Postgres
connections used by models are a different thing, in `service/connections/`.

## Interface

- [`PostgresCatalogDriver.ts`](PostgresCatalogDriver.ts):
  `PostgresCatalogDriver(url, options)`, with `run`/`all`/`get`,
  `transaction`, `isUniqueViolation`, `holdStoreLock()`, `opened()`, `holdsStore`, `onTakenOver`,
  `startHealthPing(intervalMs)`, `readShape()`, `shapeOfFreshStore(create)`,
  `close()`, and `reachability`. Built by `StorageManager`; also by
  `test_helpers/spec_catalog.ts`.
- [`catalog_health.ts`](catalog_health.ts): `isConnectionFailure(err)` (used by
  `StorageManager` and `service/versions/version_service.ts`),
  `recordStoreBackend`, `CatalogReachability`.
- [`numbered_params.ts`](numbered_params.ts) and
  [`postgres_shape.ts`](postgres_shape.ts): used only by the driver.

## Domain model

It owns no records. It works on the same catalog tables as the embedded store,
in the connecting role's default schema, with their own `schema_migrations`
ledger. Its one piece of state is reachability: whether the server answered
its last query or ping.

## Architecture

- **One statement at a time.** A `pg` pool sits behind a `storeConn` lock, as
  on the embedded store: the repositories were written for a single writer
  whose reads and writes never interleave.
- **Parameters and types.** [`numbered_params.ts`](numbered_params.ts)
  rewrites the catalog's positional `?` parameters to `$1`, `$2`, …, skipping
  quoted text and comments. Type parsers read `int8` as `BigInt`, JSON as
  text and `timestamp` as a UTC `Date`, so a repository reads the same value
  from either backend. Every session sets `TimeZone=UTC`.
- **One process per store.** `holdStoreLock()` takes a Postgres advisory lock
  keyed on the schema, on a session held until `close()`. `StorageManager`
  takes it before migrating. From then on every write runs on that session, so
  none can land after the lock is gone. Until the boot calls `opened()`, a
  lost lock fails the statement and the boot starts over. After that, the next
  write or ping takes it back; if another process took it meanwhile, this
  server refuses every write (`StoreLockUnavailableError`) and stays not ready
  until it is restarted.
- **Health.** Each statement records whether the server answered.
  `startHealthPing` sends `SELECT 1` on its own interval (5 s by default),
  outside the statement queue. `catalog_health.ts` logs `store_unreachable` /
  `store_reachable` on each change, and reports the
  `publisher_store_backend`, `publisher_store_reachable` and
  `publisher_store_unreachable_total` metrics for either backend.
- **Timeouts.** Connecting times out after 5 s and a statement after 30 s by
  default, so an unreachable server cannot hold the queue or readiness.
- **Shape check.** Postgres spells types and defaults its own way, so the
  declared shape is built in a scratch schema on the same server
  (`shapeOfFreshStore`) and compared with `readShape`
  ([`postgres_shape.ts`](postgres_shape.ts)), reusing the comparison in
  `duckdb/schema_shape.ts`.
- **Imports in:** `../catalog_driver`, `../catalog_shape`,
  `../duckdb/schema_shape`, `logger`, `telemetry`,
  `errors`, `driver_errors`, `service/locks`; `pg`.
- **Specs.** `catalog_postgres.spec.ts` and `catalog_driver_postgres.spec.ts`
  run against the Postgres server `PUBLISHER_TEST_POSTGRES_URL` names, and are
  skipped when it is unset. `catalog_health.spec.ts` and
  `postgres_url_secrecy.spec.ts` need no server.

## Where to start reading

1. [`PostgresCatalogDriver.ts`](PostgresCatalogDriver.ts): the driver and its
   store lock.
2. [`catalog_health.ts`](catalog_health.ts): what counts as an outage.
3. [`numbered_params.ts`](numbered_params.ts): the one SQL rewrite.
