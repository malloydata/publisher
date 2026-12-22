# admin

## Purpose

The admin API's domain: the DuckLake catalogs in one configured Postgres
database, their schemas and tables, their snapshots, and the loads, merges
and compactions that write those tables. A catalog is a Postgres schema
holding DuckLake's `ducklake_metadata` table, named by that schema. Nothing
here is registered or stored by Publisher: everything is read from, and
written to, the catalog database and the catalog's data path.

The API contract is `admin-api-doc.yaml` at the repo root. The user guide is
[`docs/ducklake.md`, "Managing DuckLake catalogs: the admin API"](../../../../../docs/ducklake.md#managing-ducklake-catalogs-the-admin-api).

It does not serve HTTP (`routes/admin.ts` does, started by
`boot/admin_server.ts` or `boot/main_server.ts`), and it does not build
materialized tables (`service/materialization/`), though it reuses
materialization's storage helpers and refuses writes into a destination's or
a sync's schema.

## Interface

**Public files:** `catalog_admin.ts`.

- [`catalog_admin.ts`](./catalog_admin.ts):
   - `catalogAdminConfig()`: reads the `admin.*` settings; null when no
     catalog database is set (the routes then answer 503). Called by
     `boot/admin_server.ts` and `boot/main_server.ts`.
   - `CatalogAdmin`: one per process, built by `boot/admin_server.ts` (a
     standalone listener, with no environments) or `boot/main_server.ts`
     (with the environment store). Its methods are the admin routes:
     `listCatalogs`, `getCatalog`, `createCatalog`, `updateCatalog`,
     `createSchema`, `deleteSchema`, `listTables`, `getTable`, `putTable`,
     `deleteTable`, `listSnapshots`, `deleteSnapshots`, `loadTable`,
     `getLoad`, `listLoads`, `compactTable`. Called by `routes/admin.ts`.
   - `CatalogAdminError`: a refusal with its HTTP status, `reason` and
     `detail`, defined in `catalog_admin_request.ts`.
- [`catalog_admin_request.ts`](./catalog_admin_request.ts) and
  [`storage_table_sql.ts`](./storage_table_sql.ts): read by
  `catalog_admin.ts` and `storage_table_load.ts`.
- [`storage_table_load.ts`](./storage_table_load.ts): read by
  `catalog_admin.ts`. Outside it, only `lostCreateRace` is imported, by
  `service/materialization/run/storage_admin.ts` (an allowlisted import).

## Domain model

- **Catalog** (`Catalog`): a DuckLake catalog in the catalog database. Its
  data path, encryption and settings are what it recorded at its creation.
  Every attach acts as the catalog's owner role (`options=-crole=<owner>`)
  when the configured role is not it, so tables the admin role creates stay
  owned by the catalog's owner.
- **Schema** and **table** (`CatalogTable`, `CatalogTableSummary`,
  `CatalogTableListing`). `main` and the reserved schema names are refused on
  a create, drop or load. A destination's build schema and a sync's schema
  are refused for writes (`SCHEMA_IS_DESTINATION`).
- **Snapshot** (`CatalogSnapshot`): DuckLake's own snapshots, listed and
  deleted (with a file-deletion grace).
- **Load** (`LoadOptions`, `LoadFormat`: `csv`, `parquet`, `xlsx`, `json`;
  `LoadResult`, `LoadRecord`): a file read under the catalog's data path into
  a table in one DuckLake transaction. A load records itself in the commit
  (author `publisher-admin`, a `{"publisherLoad":1,…}` message), so
  `getLoad` and `listLoads` read loads back from the catalog's snapshots. A
  **copy** or **define** writes a `{"publisherTable":1,…}` record the same way.
- **Merge**: Parquet objects applied to a table by key under a schema
  contract (`mergeStorageTable`).
- **Idempotency**: a write with an `Idempotency-Key` is keyed (`Arrival`): a
  repeat replays what the key committed instead of writing again.
- **Refusals**: `CatalogAdminError` (status, `reason`, `detail`),
  `LoadRefusalError`, and the post-commit errors (`PostApplyError`,
  `CommittedLoadError`, `FlushOutcomeUnknownError`), which say a write may
  already be committed.

## Architecture

| File                                                     | Holds                                                                                                                                              |
| -------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`catalog_admin.ts`](./catalog_admin.ts)                 | Config, `CatalogAdmin` (each route's operation, refusals), table locks, load slots, idempotent replay                                              |
| [`catalog_admin_request.ts`](./catalog_admin_request.ts) | `CatalogAdminError` and the request validation: bodies, names, limits, cursors, the `Idempotency-Key` digest                                       |
| [`storage_table_load.ts`](./storage_table_load.ts)       | The data-path check, `loadStorageTable`, `mergeStorageTable`, `defineStorageTable`, `compactStorageTable`, the load and table records, file checks |
| [`storage_table_sql.ts`](./storage_table_sql.ts)         | The reader SQL, the load layout and its schema contract (`LoadRefusalError`), the merge and replace statements, row-width arithmetic               |
| [`empty_table_stats.ts`](./empty_table_stats.ts)         | `leaveTableStats`: the DuckLake statistics row a table that never held a row lacks, left after a write that leaves it empty                        |

**Concurrency.** Two kinds of limit:

- **Load slots**: `CatalogAdmin.slots`, a `LoadSlots` from
  `service/query/query_concurrency.ts`, sized by `admin.loadSlots` (one when
  absent). A heavy write waits for a slot for a bounded time.
- **Postgres advisory locks** in the catalog database, so every process and
  replica contends for the same ones: `adminTable` per table (a held lock is
  refused 503 `LOAD_BUSY`, never waited on) and `adminSchema` per schema
  (`deleteSchema` exclusive, every table write shared). A keyed write first
  takes a lock on its key, so a duplicate waits for the running write (409
  `LOAD_IN_PROGRESS` past the bound). These are ranks 68 and 70 in
  [server-domain.md §2.1](../../../../../docs/design/server-domain.md#21-ranks),
  not in-process locks; `service/locks/` does not make them.

**Persistence.** The catalog database (Postgres, through `pg`) and the
catalog's data path (local, S3, GCS or Azure), through a DuckDB session
with the DuckLake catalog attached. No Publisher store is touched.

**Dependencies in:** `settings`, `service/connections/` (`connection`,
DuckLake types, `destination_overlap`, `gcs_s3_utils`, `postgres_conninfo`,
`statement_usage`), `service/duckdb/` (`duckdb_session_setup`,
`duckdb_lockdown`, `single_select`), `service/materialization/` (its index,
`run/materialization_build_session`, `run/storage_admin`,
`run/incremental_apply`, and `domain/` helpers),
`service/query/query_concurrency.ts`, `service/server_root/environment_ports.ts`,
`service/core/` (`quoting`, `bounded_sql`, `simulation`,
`reserved_catalog_names`, `package_revision`), `service/address/digest.ts`.

**Dependencies out:** `boot/admin_server.ts`, `boot/main_server.ts`,
`routes/admin.ts`, `service/materialization/run/storage_admin.ts`.

## Where to start reading

1. [`docs/ducklake.md`, the admin API section](../../../../../docs/ducklake.md#managing-ducklake-catalogs-the-admin-api).
2. [`catalog_admin.ts`](./catalog_admin.ts): the header, `catalogAdminConfig`, then `CatalogAdmin` from `listCatalogs` to `loadTable`, and `withTableLock`.
3. [`storage_table_load.ts`](./storage_table_load.ts): `loadStorageTable`, then `mergeStorageTable`.
