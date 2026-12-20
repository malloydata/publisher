# Dialects

The **connection-type registry**: what Publisher knows about a connection by
its _configured type_ (`postgres`, `bigquery`, `ducklake`, `publisher`, …).
That is distinct from what Malloy's _dialect_ can do, which is the capability
table `materialization/domain/dialect.ts`, keyed by Malloy's `dialectName`. The
two keys differ. `duckdb`, `motherduck` and `ducklake` share the dialect
`duckdb`, Redshift connects as `postgres`, and a `publisher` proxy has no
dialect of its own. A branch on the configured type reads this registry, and a
branch on the dialect reads the capability table. Neither is derived from the
other at a branch. In
[server-domain.md](../../../../../../docs/design/server-domain.md#e1-core-candidates)
connections are a subdomain still to be gathered (Appendix E's "Connections,
credentials, introspection" group, decided to move in SD-P7, planned). This
directory is its per-type half. The user-facing contract is
[`docs/connections.md`](../../../../../../docs/connections.md).

## The model

**`ConnectionDialect<T>`** (`types.ts`) is one type's entry. It holds no state.
It is a frozen record of facts and functions:

- `attributes`: the API's `ConnectionAttributes` (its `dialectName`, whether
  it pools, persists and streams). They come from `CONNECTION_TYPE_DIALECTS`,
  plus `canPersist`, which is the capability row's `!readOnly`. A `publisher`
  entry has none until it resolves.
- `validateShape`: the type's own config-load checks. `coreEntry`: the Malloy
  core connection entry it assembles into.
- `introspector`: how it lists schemas and tables (`forwardsTableReads` on a
  proxy, whose remote quotes the path itself).
- `lockedDown`, `fileNamed`, `fileCleanup`: flags for the DuckDB family. These
  are a locked-down instance, a `<name>.duckdb` file, and that file's
  retirement on delete.
- `attached`: how a database of this type is attached to a DuckDB connection
  (`attachedDatabases[]`).
- `passthrough` (**exactly** the `FederatedSourceType`s: bigquery, snowflake,
  postgres, mysql): `federate` sets the source's credentials on a
  _build-scoped_ DuckDB session and returns a `FederatedHandle` (a project, a
  secret name, or a fresh `__publisher_source_` alias, with an optional `close`
  for tunnels and broker sessions). `wrap` writes the native passthrough call.
  Source credentials are never set on a serve connection.
- `destination` (**exactly** the catalog type, `ducklake`): attach a catalog
  as a storage destination or a managed connection (read-only for serving,
  writable only on a transient build session), its `overlap` with another
  connection, and its build-session settings.

`Carried<>` makes `passthrough` and `destination` required on exactly those
types and absent elsewhere, so an entry that disagrees with materialization's
domain does not compile.

**`CONNECTION_DIALECTS`** (`index.ts`) is total over `ConnectionType`, so a new
type does not compile until it has an entry. It is looked up with
`Object.hasOwn`, so `constructor` is not a type. `federateSourceForPassthrough`
is the one entry point to `passthrough.federate`.

**DuckLake** is the largest entry, because the catalog is where extracts and
storage destinations live. `ducklake.ts` covers the attach: the format
preflight, the create-race retry, the scoped storage secret, the managed search
path and first-attach settings. `ducklake_catalog.ts` reads what an attached
catalog records about itself (its settings, schema paths, partition keys) and
derives the storage-secret scope from its data path. `ducklake_inlining.ts`
reconciles data inlining: a catalog Publisher creates records 0, and one that
records more is left as it is and warned about (`ducklake-data-inlining-on`).
Two module-level maps are this directory's only state, and neither has a lock.
`ducklake_inlining.ts` keeps each catalog's recorded limit for that warning.
`ducklake_catalog.ts` keeps the storage-secret scope each managed connection
was secured with, held weakly by DuckDB instance, so a later check holds
files to the scope that was built rather than one recomputed from a catalog
that may have changed.

## Map

| File                    | Holds                                                                                                                                   |
| ----------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `index.ts`              | `CONNECTION_DIALECTS`, the lookup, `federateSourceForPassthrough`                                                                       |
| `types.ts`              | The entry's shape, `CONNECTION_TYPE_DIALECTS`, `attributesOf`, the passthrough, destination, introspector and forwarded-collation types |
| `bigquery.ts`           | BigQuery's entry: credentials, client, passthrough attach                                                                               |
| `snowflake.ts`          | Snowflake's entry: key normalization, passthrough secret                                                                                |
| `postgres.ts`           | Postgres's entry: passthrough ATTACH under a private alias, proxy tunnel                                                                |
| `mysql.ts`              | MySQL's entry: session setup, passthrough ATTACH                                                                                        |
| `databricks.ts`         | Databricks's entry                                                                                                                      |
| `sqlserver.ts`          | SQL Server's entry                                                                                                                      |
| `trino.ts`              | Trino's entry                                                                                                                           |
| `duckdb.ts`             | DuckDB's entry: the file-named, locked-down connection and its attached databases                                                       |
| `motherduck.ts`         | MotherDuck's entry                                                                                                                      |
| `ducklake.ts`           | DuckLake's entry and the catalog attach (destination)                                                                                   |
| `ducklake_catalog.ts`   | Reads of an attached catalog's own metadata; the storage-secret scope                                                                   |
| `ducklake_inlining.ts`  | Data-inlining reconcile on attach, and its warning                                                                                      |
| `publisher.ts`          | The `publisher` proxy type: attributes resolved at runtime, credential refusal                                                          |
| [`sql/`](sql/README.md) | Each Malloy dialect's SQL text row (keyed by dialect, not type)                                                                         |

`destination_attach.golden.json` pins each destination attach's statements. The
`*_conservation.spec.ts` files pin behaviour that the registry moved out of
`connection.ts` and its neighbours.

## Seams

- **Depends on:** `materialization/domain` (`dialect.ts` for `CAPABILITIES`
  and `DialectName`, `same_catalog_build.ts`, `source_connection_type.ts`), and
  the flat connection helpers in `service/`: `duckdb_lockdown`,
  `duckdb_session_setup`, `introspection_helpers`, `introspection_sql`,
  `gcs_s3_utils`, `quoting`, `postgres_conninfo`, `proxy`, `google_credentials`
  and the rest of Appendix E's connections group. `sessions/duckdb_attach.ts`
  (postgres). It imports nothing from `environment.ts`, `package.ts` or
  `materialization/run`.
- **Depended on by:** the connection layer (`service/connections/connection.ts`,
  `connection_config.ts`, `connection_service.ts`, `connection_type.ts`,
  `db_utils.ts`, `destination_overlap.ts`, `catalog_admin.ts`,
  `controller/connection.controller.ts`). Materialization's build side uses it
  for the federation in `run/materialization_build_session.ts`, for the origin
  reads in `run/*_origin_read.ts`, and for managed builds, DuckLake stats and
  metadata, storage loads and `subselect.ts`. `serve/collation/bigquery.ts`,
  simulation, `extracts/mysql_describe.ts` and `trino_session.ts` use it too.
  `service/environment/environment.ts` imports `ducklake_catalog.ts` and
  `ducklake_inlining.ts`.
- **Rule:** keyed by configured type only. A fact keyed by Malloy dialect goes
  in `materialization/domain/dialect.ts` (capabilities) or `sql/` (SQL text).
