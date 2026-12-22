# types

## Purpose

The **connection-type registry**: what Publisher knows about a connection by
its _configured type_ (`postgres`, `bigquery`, `ducklake`, `publisher`, …).
That is distinct from what Malloy's _dialect_ can do, which is the capability
table `materialization/domain/dialect.ts`, keyed by Malloy's `dialectName`. The
two keys differ. `duckdb`, `motherduck` and `ducklake` share the dialect
`duckdb`, Redshift connects as `postgres`, and a `publisher` proxy has no
dialect of its own. A branch on the configured type reads this registry, and a
branch on the dialect reads the capability table. Neither is derived from the
other at a branch.

It does not build or hold connections: that is the parent,
[`connections/`](../README.md). It does not hold each dialect's SQL text:
that is [`materialization/run/sql/`](../../materialization/run/sql/README.md),
keyed by dialect. The user-facing contract is
[`docs/connections.md`](../../../../../../docs/connections.md).

## Interface

**Public files:** `index.ts`.

- [`index.ts`](./index.ts): `CONNECTION_DIALECTS` (one entry per
  `ConnectionType`), `connectionDialectOf(type)`,
  `registeredConnectionType(type)`, and `federateSourceForPassthrough`, the one
  entry point to an entry's `passthrough.federate`. It re-exports the entry
  types (`ConnectionDialect`, `ConnectionType`, `ConnectionAttributes`,
  `CoreConnectionEntry`, `FederatedSourceType`).
- [`types.ts`](./types.ts): the entry's shape, `CONNECTION_TYPE_DIALECTS`,
  `attributesOf`, and the passthrough, destination, introspector,
  relation-kind and forwarded-collation types.
- Per-type modules imported directly by name where a caller needs one type's
  helpers, for example `bigquery.ts` (`serve/collation/bigquery.ts`),
  `ducklake_catalog.ts` and `ducklake_inlining.ts`
  (`environment/environment.ts`, `admin/`), `trino_session.ts` and
  `snowflake_session.ts` (`extracts/`, `materialization/run/`).

The declared public file is `types` (`index.ts`), as part of the
`service/connections` entry in
[`module_public.mjs`](../../../../module_public.mjs). Direct imports of the
other files from `materialization/run/` and `materialization/run/sql/` are
allowlisted there as `reorg` edges.

Callers, by directory: `connections/` (`connection.ts`, `connection_config.ts`,
`connection_type.ts`, `db_utils.ts`, `destination_overlap.ts`),
`controller/connection.controller.ts`, `usecases/connections.ts`, `admin/`,
`environment/`, `extracts/`, `core/simulation.ts`, and materialization:
`run/` (the build session, passthrough builds, origin reads, managed builds,
DuckLake metadata and stats), `run/sql/`, `serve/collation/`,
`domain/dialect.ts` and `domain/source_connection_type.ts`.

## Domain model

**`ConnectionDialect<T>`** ([`types.ts`](./types.ts)) is one type's entry. It
holds no state. It is a frozen record of facts and functions:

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

**`CONNECTION_DIALECTS`** ([`index.ts`](./index.ts)) is total over
`ConnectionType`, so a new type does not compile until it has an entry. It is
looked up with `Object.hasOwn`, so `constructor` is not a type.

## Architecture

| File                                             | Holds                                                                                                              |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------ |
| [`index.ts`](./index.ts)                         | `CONNECTION_DIALECTS`, the lookup, `federateSourceForPassthrough`                                                  |
| [`types.ts`](./types.ts)                         | The entry's shape, `CONNECTION_TYPE_DIALECTS`, `attributesOf`, the passthrough, destination and introspector types |
| [`bigquery.ts`](./bigquery.ts)                   | BigQuery's entry: credentials, client, passthrough attach                                                          |
| [`snowflake.ts`](./snowflake.ts)                 | Snowflake's entry: key normalization, passthrough secret                                                           |
| [`snowflake_session.ts`](./snowflake_session.ts) | A Snowflake describe's session: one statement, describe only, cancelled at its deadline                            |
| [`postgres.ts`](./postgres.ts)                   | Postgres's entry: passthrough ATTACH under a private alias, proxy tunnel                                           |
| [`mysql.ts`](./mysql.ts)                         | MySQL's entry: session setup, passthrough ATTACH                                                                   |
| [`databricks.ts`](./databricks.ts)               | Databricks's entry                                                                                                 |
| [`sqlserver.ts`](./sqlserver.ts)                 | SQL Server's entry                                                                                                 |
| [`trino.ts`](./trino.ts)                         | Trino's entry                                                                                                      |
| [`trino_session.ts`](./trino_session.ts)         | A Trino extract's own session on the coordinator's REST protocol, for the describe and the build's read            |
| [`duckdb.ts`](./duckdb.ts)                       | DuckDB's entry: the file-named, locked-down connection and its attached databases                                  |
| [`motherduck.ts`](./motherduck.ts)               | MotherDuck's entry                                                                                                 |
| [`ducklake.ts`](./ducklake.ts)                   | DuckLake's entry and the catalog attach (destination)                                                              |
| [`ducklake_catalog.ts`](./ducklake_catalog.ts)   | Reads of an attached catalog's own metadata; the storage-secret scope                                              |
| [`ducklake_inlining.ts`](./ducklake_inlining.ts) | Data-inlining reconcile on attach, and its warning                                                                 |
| [`ducklake_version.ts`](./ducklake_version.ts)   | The catalog-format range the pinned DuckDB engine attaches without migration                                       |
| [`publisher.ts`](./publisher.ts)                 | The `publisher` proxy type: attributes resolved at runtime, credential refusal                                     |

**DuckLake** is the largest entry, because the catalog is where extracts and
storage destinations live. `ducklake.ts` covers the attach: the format
preflight (against `ducklake_version.ts`), the create-race retry, the scoped
storage secret, the managed search path and first-attach settings.
`ducklake_catalog.ts` reads what an attached catalog records about itself (its
settings, schema paths, partition keys) and derives the storage-secret scope
from its data path. `ducklake_inlining.ts` reconciles data inlining: a catalog
Publisher creates records 0, and one that records more is left as it is and
warned about (`ducklake-data-inlining-on`). See
[`docs/ducklake.md`](../../../../../../docs/ducklake.md).

**State and concurrency.** Two module-level maps are this directory's only
state, and neither has a lock. `ducklake_inlining.ts` keeps each catalog's
recorded limit for that warning. `ducklake_catalog.ts` keeps the
storage-secret scope each managed connection was secured with, held weakly by
DuckDB instance, so a later check holds files to the scope that was built
rather than one recomputed from a catalog that may have changed.

**Dependencies in:** `materialization/domain` (`dialect.ts` for
`CAPABILITIES` and `DialectName`, `same_catalog_build.ts`,
`source_connection_type.ts`), the leaf helpers of
[`connections/`](../README.md) (`gcs_s3_utils`, `postgres_conninfo`, `proxy`,
`cloud_storage_secret`, `azure_introspection`, `google_credentials`,
`gcp_impersonation`, `introspection_helpers`, `introspection_sql`,
`managed_catalog_scope`, `connection_type`),
[`duckdb/`](../../duckdb/README.md) (`duckdb_lockdown`, `duckdb_session_setup`,
`ducklake_catalog_unavailable`), `core/` (`quoting`, `bounded_sql`,
`reserved_catalog_names`), `sessions/duckdb_attach.ts` and
`extracts/describe_timeout`. It does not import `connection.ts`,
`environment/` or `package/`.

**Tests.** `destination_attach.golden.json` pins each destination attach's
statements. The `*_conservation.spec.ts` files pin behaviour that the registry
moved out of `connection.ts` and its neighbours.

**Rule:** keyed by configured type only. A fact keyed by Malloy dialect goes
in `materialization/domain/dialect.ts` (capabilities) or
`materialization/run/sql/` (SQL text). In
[server-domain.md](../../../../../../docs/design/server-domain.md#e1-core-candidates)
connections are Appendix E's "Connections, credentials, introspection" group;
this directory is its per-type half.

## Where to start reading

1. [`types.ts`](./types.ts): `ConnectionDialect` and `ConnectionEntry`.
2. [`index.ts`](./index.ts): the registry and its lookup.
3. [`postgres.ts`](./postgres.ts): a mid-sized entry with passthrough.
4. [`ducklake.ts`](./ducklake.ts): the destination entry and catalog attach.
