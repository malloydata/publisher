# connections

## Purpose

Connections: turning an environment's configured connections into the Malloy
connections Publisher queries through. That covers config validation and
assembly, building each driver's connection (DuckDB, DuckLake, Postgres,
BigQuery, Snowflake, SQL Server, …), credentials and cloud-storage secrets,
schema and table introspection, the public view of a config, digests, and the
metadata and usage records each statement carries.

It does not hold per-type facts; those are the registry in
[`types/`](./types/README.md), keyed by configured type. It does not own
DuckDB instances (lockdown, sharing, memory, the statement gate); that is
[`duckdb/`](../duckdb/README.md). It does not pool sessions; that is the
broker in `sessions/` ([`docs/database-sessions.md`](../../../../../docs/database-sessions.md)).
It does not decide when an environment's connections are rebuilt; that is
`Environment` in [`environment/`](../environment/). The user-facing
contract is [`docs/connections.md`](../../../../../docs/connections.md).

## Interface

**Public files:** `connection.ts`, `connection_config.ts`, `connection_type.ts`,
`databricks_driver.ts`, `managed_catalog_scope.ts`, `query_metadata.ts`,
`real_columns.ts`, `types/index.ts` and `unreadable_secret.ts`.

Other files are imported from outside only on allowlisted edges.

- [`connection.ts`](./connection.ts): `buildEnvironmentMalloyConfig` (an
  environment's Malloy config and its connections), `testConnectionConfig`,
  the DuckLake attaches (`attachDuckLakeForCreate`, `attachDuckLakeReadOnly`,
  `…ReadWrite`), `connectionDigestReaders`, and `InternalConnection`.
  Importing it installs the DuckDB patches from [`duckdb/`](../duckdb/README.md)
  (instance sharing, statement gate, hard close, statement lockdown, spill
  marking), in that order.
- [`connection_config.ts`](./connection_config.ts):
  `assembleEnvironmentConnections`, shape validation, storage-destination
  validation and paths, `getStaticConnectionAttributes`,
  `connectionPoolSizes`, `PACKAGE_SANDBOX_CONNECTION`.
- [`connection_type.ts`](./connection_type.ts): the configured type recorded
  on each resolved Malloy connection (`recordConnectionType`,
  `connectionTypeOf`, `remoteConnectionTypeOf`), managed-connection schemas,
  and the extract-bound scope.
- [`real_columns.ts`](./real_columns.ts): `readRealColumns`, which columns
  of a table its database says are stored ones.
- [`databricks_driver.ts`](./databricks_driver.ts): `databricksDriver`, the
  driver Malloy's Databricks connection uses, its HTTPS agents set to check
  the server's certificate.
- [`query_metadata.ts`](./query_metadata.ts): `mergeQueryMetadata`,
  `queryMetadataViolations` and the query context a statement is tagged with.
- [`db_utils.ts`](./db_utils.ts): `getSchemasForConnection`,
  `listTablesForSchema` and the forwarded reads of a `publisher` proxy.
- [`connection_public_view.ts`](./connection_public_view.ts):
  `toPublicConnection(s)`, `mergeConnectionUpdate` and `movedConnectionNames`.
- [`statement_usage.ts`](./statement_usage.ts): `meterStatement` and the
  `statement_usage` record.
- [`managed_catalog_scope.ts`](./managed_catalog_scope.ts):
  `managedCatalogRefusal`, the bound-catalog read checks, and
  `managedTextRefusal`, the one rule for model text on a managed connection.

Callers, by directory: `environment/`, `server_root/`, `package/` and
`package/load/`, `query/`, `extracts/`, `materialization/` (mostly `run/`,
also `plan/`, `serve/`), `sessions/`, `syncs/`, `admin/`, `package_sources/`,
`logs/`, `duckdb/`, `core/` (`simulation.ts`, through `types/`),
`controller/`, `routes/`, `usecases/`, `mcp/tools/`,
`retrieval/index/`.

## Domain model

- **Connection config** (`ApiConnection` from the OpenAPI schema, and
  `InternalConnection`): what the environment's config or the API declares.
  `assembleEnvironmentConnections` validates and assembles it, then
  `buildEnvironmentMalloyConfig` builds the live connections.
- **Environment Malloy config** (`EnvironmentMalloyConfig`): the connections
  one environment resolves by name. A connection edit builds a new generation
  while the old one drains; see
  [`docs/database-sessions.md` §2](../../../../../docs/database-sessions.md#2-connection-identity-across-edits).
- **Configured type** (`connection_type.ts`): a Malloy connection carries only
  its dialect, so the type (`duckdb` vs `ducklake`, a `publisher` proxy and
  its remote type) is recorded beside it in weak maps.
- **Storage destination**: a DuckLake catalog stored tables are written to,
  declared per environment and validated in `connection_config.ts`;
  [`destination_overlap.ts`](./destination_overlap.ts) warns when a
  connection reaches one. See
  [`docs/connections.md`](../../../../../docs/connections.md#storage-destinations).
- **Managed connection**: a DuckLake connection whose SQL is held to `main`
  and its `readableSchemas` ([`managed_catalog_scope.ts`](./managed_catalog_scope.ts),
  [`same_catalog_tables.ts`](./same_catalog_tables.ts)).
- **Digest**: a connection's hash that goes into every stored table's
  address. [`secret_free_digest.ts`](./secret_free_digest.ts) keeps
  credentials out of it; [`connection_digest_peers.ts`](./connection_digest_peers.ts)
  says which connections may share one.
- **Query metadata** and **statement usage**: the per-statement tag bag a
  warehouse sees, and the usage record a metered statement emits. See
  [`docs/query-metadata.md`](../../../../../docs/query-metadata.md).

## Architecture

| Group                          | Files                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| ------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Build and lifecycle            | [`connection.ts`](./connection.ts)                                                                                                                                                                                                                                                                                                                                                                                                                               |
| Config and type                | [`connection_config.ts`](./connection_config.ts), [`connection_type.ts`](./connection_type.ts), [`connection_public_view.ts`](./connection_public_view.ts)                                                                                                                                                                                                                                                                                                       |
| Per-type registry              | [`types/`](./types/README.md)                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| Driver wrappers                | [`snowflake_connection.ts`](./snowflake_connection.ts), [`sqlserver_connection.ts`](./sqlserver_connection.ts), [`mysql_session_guard.ts`](./mysql_session_guard.ts), [`databricks_driver.ts`](./databricks_driver.ts), [`databricks_session_setup.ts`](./databricks_session_setup.ts), [`bigquery_request_timeout.ts`](./bigquery_request_timeout.ts), [`bigquery_truncation.ts`](./bigquery_truncation.ts), [`bigquery_table_get.ts`](./bigquery_table_get.ts) |
| Credentials and tunnels        | [`postgres_conninfo.ts`](./postgres_conninfo.ts), [`proxy.ts`](./proxy.ts) (SSH), [`gcp_impersonation.ts`](./gcp_impersonation.ts), [`google_credentials.ts`](./google_credentials.ts), [`cloud_storage_secret.ts`](./cloud_storage_secret.ts), [`gcs_s3_utils.ts`](./gcs_s3_utils.ts), [`azure_paths.ts`](./azure_paths.ts)                                                                                                                                     |
| Introspection                  | [`db_utils.ts`](./db_utils.ts), [`introspection_helpers.ts`](./introspection_helpers.ts), [`introspection_sql.ts`](./introspection_sql.ts), [`azure_introspection.ts`](./azure_introspection.ts), [`record_column_type.ts`](./record_column_type.ts)                                                                                                                                                                                                             |
| Destinations and managed scope | [`destination_overlap.ts`](./destination_overlap.ts), [`managed_catalog_scope.ts`](./managed_catalog_scope.ts), [`same_catalog_tables.ts`](./same_catalog_tables.ts)                                                                                                                                                                                                                                                                                             |
| Digests                        | [`secret_free_digest.ts`](./secret_free_digest.ts), [`connection_digest_peers.ts`](./connection_digest_peers.ts)                                                                                                                                                                                                                                                                                                                                                 |
| Per-statement context          | [`query_metadata.ts`](./query_metadata.ts), [`query_metadata_metrics.ts`](./query_metadata_metrics.ts), [`statement_usage.ts`](./statement_usage.ts), [`statement_cancel.ts`](./statement_cancel.ts)                                                                                                                                                                                                                                                             |

Several helpers are leaves that import no connection module, so both
`connection.ts` and `types/` can use them: `postgres_conninfo.ts`,
`cloud_storage_secret.ts`, `azure_introspection.ts`,
`introspection_helpers.ts`.

**Concurrency and state.** No lock is taken here; the `connections` lock
(rank 20) is held by `Environment`. Module state is weak maps keyed by
connection or config object: the recorded type and config
(`connection_type.ts`), table-member caches and in-flight reads
(`db_utils.ts`), storage-secret renewal and DuckLake catalog checks
(`connection.ts`), digest peers, same-catalog verdicts, and process-wide maps
for impersonated GCP clients and Postgres trust bundles.
[`statement_cancel.ts`](./statement_cancel.ts) carries a statement's abort
signal and cancel record in `AsyncLocalStorage`. Sessions for Postgres and SQL
Server come from the broker (`sessions/`); DuckDB statements go through
[`duckdb/`](../duckdb/README.md)'s gate.

**Persistence.** Nothing in the catalog store. `connection.ts` and
`connection_config.ts` name on-disk DuckDB files: a `duckdb` connection's
`<name>.duckdb` and storage destinations under `.storage-destinations/`.

**Dependencies in:** `types/`, `duckdb/`, `sessions/` (the broker instance, scope, cap findings,
Postgres and SQL Server sessions, DuckDB attach), `core/` (quoting,
bounded SQL, deadline, simulation), `address/digest`, `query/`
(`query_concurrency`), `package/model`, `materialization/domain`, and the
`src/` root (logger, errors, config, settings, telemetry).

## Where to start reading

1. [`connection_config.ts`](./connection_config.ts): what a config may say.
2. [`connection.ts`](./connection.ts): `buildEnvironmentMalloyConfig`.
3. [`types/README.md`](./types/README.md): the per-type registry.
4. [`connection_type.ts`](./connection_type.ts): how a resolved connection's
   type is known.
