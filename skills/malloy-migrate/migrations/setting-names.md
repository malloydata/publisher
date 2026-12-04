<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# setting-names: deprecated setting names to derived names

| | |
| --- | --- |
| id | `setting-names` |
| since | 0.15.0 |
| kind | breaking: the deprecated names still work and warn at startup until 1.0.0, which refuses them |
| applies to | environment files, compose and Kubernetes files, scripts, CLI flags, `publisher.config.json` |

Every setting has one name derived from its key: the variable is `PUBLISHER_` plus the key in upper snake case, the flag is `--` plus the key in kebab case (a boolean also has `--no-`), and the file key is the key. The names in the table below are the deprecated ones.

## Detect

Search the files in scope for every name in the **Deprecated names** column: as a variable (`NAME=`, `NAME:` in YAML, `-e NAME`, `env:` entries), as a flag in a start command, and, for a name marked (file), as a key in `publisher.config.json`. Search by name, with the patterns in SKILL.md's *Read setting names, not files*; never open these files whole. Report file, line and name, never the value. Read a value only where the **Carrying the value across** column needs it, that setting's line alone.

If the same setting is set under a deprecated name and its derived name with different values, startup already fails; report both lines.

## Fix

Rename each one to the name in the **Variable**, **Flag** or **File key** column, in the same place.

The **Carrying the value across** column says whether the value can be copied. Where it says the old name read the value differently, or said the opposite, write the value it gives; do not copy the old one. A boolean under the derived name accepts `true`/`false`, `1`/`0`, `yes`/`no` and `on`/`off`.

If a derived name is already set for the same setting, keep one line, ask which value is meant, and remove the other.

<!-- settings-migration:renamed:start (generated from packages/server/src/settings/registry; run `bun run generate-settings-reference` in packages/server) -->

| Setting | Deprecated names | Variable | Flag | File key | Carrying the value across |
| --- | --- | --- | --- | --- | --- |
| `environments` | `projects` (file) | none | none | `environments` | Copy the value as it is. |
| `root` | `SERVER_ROOT`, `--server_root` | `PUBLISHER_ROOT` | `--root` | none | Copy the value as it is. |
| `config` | `PUBLISHER_CONFIG_PATH` | `PUBLISHER_CONFIG` | `--config` | none | Copy the value as it is. |
| `initializeStorage` | `INITIALIZE_STORAGE` | `PUBLISHER_INITIALIZE_STORAGE` | `--initialize-storage`, `--no-initialize-storage`, `--init` | none | The old variable was on only for exactly `true`: write `true` there and `false` for any other value, since it read `1` and `yes` as off. |
| `watchEnvironments` | `PUBLISHER_WATCH` | `PUBLISHER_WATCH_ENVIRONMENTS` | `--watch-environments`, `--watch-env` | none | Copy the value as it is. |
| `mcp.port` | `MCP_PORT`, `--mcp_port` | `PUBLISHER_MCP_PORT` | `--mcp-port` | `mcp.port` | Copy the value as it is. |
| `mcp.host` | `MCP_HOST`, `--mcp_host` | `PUBLISHER_MCP_HOST` | `--mcp-host` | `mcp.host` | Copy the value as it is. |
| `mcp.corsOrigins` | `MCP_CORS_ORIGINS` | `PUBLISHER_MCP_CORS_ORIGINS` | `--mcp-cors-origins` | `mcp.corsOrigins` | Copy the value as it is. |
| `mcp.configFileEnabled` | `PUBLISHER_NO_MCP_CONFIG`, `--no-mcp-config` | `PUBLISHER_MCP_CONFIG_FILE_ENABLED` | `--mcp-config-file-enabled`, `--no-mcp-config-file-enabled` | `mcp.configFileEnabled` | The deprecated names say the opposite of the setting: where the old variable was set to a true value, write `false`, and otherwise `true`; the old flag becomes `--no-mcp-config-file-enabled`. |
| `mcp.appOrigin` | `MCP_APP_ORIGIN` | `PUBLISHER_MCP_APP_ORIGIN` | `--mcp-app-origin` | `mcp.appOrigin` | Copy the value as it is. |
| `admin.port` | `--admin_port` | `PUBLISHER_ADMIN_PORT` | `--admin-port` | `admin.port` | Copy the value as it is. |
| `admin.host` | `--admin_host` | `PUBLISHER_ADMIN_HOST` | `--admin-host` | `admin.host` | Copy the value as it is. |
| `query.maxRows` | `PUBLISHER_MAX_QUERY_ROWS` | `PUBLISHER_QUERY_MAX_ROWS` | `--query-max-rows` | `query.maxRows` | Copy the value as it is. |
| `query.maxResponseBytes` | `PUBLISHER_MAX_RESPONSE_BYTES` | `PUBLISHER_QUERY_MAX_RESPONSE_BYTES` | `--query-max-response-bytes` | `query.maxResponseBytes` | Copy the value as it is. |
| `query.defaultRowLimit` | `PUBLISHER_DEFAULT_QUERY_ROW_LIMIT` | `PUBLISHER_QUERY_DEFAULT_ROW_LIMIT` | `--query-default-row-limit` | `query.defaultRowLimit` | Copy the value as it is. |
| `query.maxConcurrent` | `PUBLISHER_MAX_CONCURRENT_QUERIES` | `PUBLISHER_QUERY_MAX_CONCURRENT` | `--query-max-concurrent` | `query.maxConcurrent` | Copy the value as it is. |
| `query.metadataEnabled` | `PUBLISHER_QUERY_METADATA` | `PUBLISHER_QUERY_METADATA_ENABLED` | `--query-metadata-enabled`, `--no-query-metadata-enabled` | `query.metadataEnabled` | `on` is `true` and `off` is `false`. |
| `memory.maxBytes` | `PUBLISHER_MAX_MEMORY_BYTES` | `PUBLISHER_MEMORY_MAX_BYTES` | `--memory-max-bytes` | `memory.maxBytes` | Copy the value as it is. |
| `memory.backpressureEnabled` | `PUBLISHER_MEMORY_BACKPRESSURE` | `PUBLISHER_MEMORY_BACKPRESSURE_ENABLED` | `--memory-backpressure-enabled`, `--no-memory-backpressure-enabled` | `memory.backpressureEnabled` | Copy the value as it is. |
| `packageLoad.workers` | `PACKAGE_LOAD_WORKERS` | `PUBLISHER_PACKAGE_LOAD_WORKERS` | `--package-load-workers` | `packageLoad.workers` | Copy the value as it is. |
| `packageLoad.jobTimeoutMs` | `PACKAGE_LOAD_JOB_TIMEOUT_MS` | `PUBLISHER_PACKAGE_LOAD_JOB_TIMEOUT_MS` | `--package-load-job-timeout-ms` | `packageLoad.jobTimeoutMs` | Copy the value as it is. |
| `packageLoad.schemaCacheBytes` | `PACKAGE_LOAD_SCHEMA_CACHE_BYTES` | `PUBLISHER_PACKAGE_LOAD_SCHEMA_CACHE_BYTES` | `--package-load-schema-cache-bytes` | `packageLoad.schemaCacheBytes` | Copy the value as it is. |
| `duckdb.extensionFetchPolicy` | `EXTENSION_FETCH_POLICY` | `PUBLISHER_DUCKDB_EXTENSION_FETCH_POLICY` | `--duckdb-extension-fetch-policy` | `duckdb.extensionFetchPolicy` | Copy the value as it is. |
| `materialization.schedulerEnabled` | `PUBLISHER_LOCAL_MATERIALIZATION_SCHEDULER` | `PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED` | `--materialization-scheduler-enabled`, `--no-materialization-scheduler-enabled` | `materialization.schedulerEnabled` | Copy the value as it is. |
| `allow.s3CredentialChain` | `S3_CREDENTIAL_CHAIN_POLICY` | `PUBLISHER_ALLOW_S3_CREDENTIAL_CHAIN` | `--allow-s3-credential-chain` | `allow.s3CredentialChain` | Copy the value as it is. |
| `authorize.bypassSecret` | `PUBLISHER_BYPASS_AUTHORIZE_SECRET` | `PUBLISHER_AUTHORIZE_BYPASS_SECRET` | none | `authorize.bypassSecret` | Copy the value as it is. |
| `logging.level` | `LOG_LEVEL` | `PUBLISHER_LOGGING_LEVEL` | `--logging-level` | `logging.level` | A value that does not parse fell back to the default with a warning; under the new name it fails startup, so check the value is valid. |
| `logging.responseBodiesEnabled` | `DISABLE_RESPONSE_LOGGING` | `PUBLISHER_LOGGING_RESPONSE_BODIES_ENABLED` | `--logging-response-bodies-enabled`, `--no-logging-response-bodies-enabled` | `logging.responseBodiesEnabled` | The deprecated names say the opposite of the setting: where the old variable was `true` or `1`, write `false`, and otherwise `true`. |
| `shutdown.drainDurationSeconds` | `SHUTDOWN_DRAIN_DURATION_SECONDS`, `--shutdown_drain_duration_seconds` | `PUBLISHER_SHUTDOWN_DRAIN_DURATION_SECONDS` | `--shutdown-drain-duration-seconds` | `shutdown.drainDurationSeconds` | Copy the value as it is. |
| `shutdown.gracefulCloseTimeoutSeconds` | `SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS`, `--shutdown_graceful_close_timeout_seconds` | `PUBLISHER_SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS` | `--shutdown-graceful-close-timeout-seconds` | `shutdown.gracefulCloseTimeoutSeconds` | Copy the value as it is. |
| `retrieval.embedding.apiKey` | `EMBEDDING_API_KEY` | `PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY` | none | `retrieval.embedding.apiKey` | Copy the value as it is. |
| `retrieval.embedding.model` | `EMBEDDING_MODEL` | `PUBLISHER_RETRIEVAL_EMBEDDING_MODEL` | `--retrieval-embedding-model` | `retrieval.embedding.model` | Copy the value as it is. |
| `retrieval.embedding.baseUrl` | `EMBEDDING_API_BASE` | `PUBLISHER_RETRIEVAL_EMBEDDING_BASE_URL` | `--retrieval-embedding-base-url` | `retrieval.embedding.baseUrl` | Copy the value as it is. |
| `retrieval.embedding.dimensions` | `EMBEDDING_DIMENSIONS` | `PUBLISHER_RETRIEVAL_EMBEDDING_DIMENSIONS` | `--retrieval-embedding-dimensions` | `retrieval.embedding.dimensions` | Copy the value as it is. |
| `retrieval.embedding.minSimilarity` | `EMBEDDING_MIN_SIMILARITY` | `PUBLISHER_RETRIEVAL_EMBEDDING_MIN_SIMILARITY` | `--retrieval-embedding-min-similarity` | `retrieval.embedding.minSimilarity` | Copy the value as it is. |
| `retrieval.embedding.connectionSchemaIndexingEnabled` | `EMBEDDING_INDEX_CONNECTION_SCHEMA` | `PUBLISHER_RETRIEVAL_EMBEDDING_CONNECTION_SCHEMA_INDEXING_ENABLED` | `--retrieval-embedding-connection-schema-indexing-enabled`, `--no-retrieval-embedding-connection-schema-indexing-enabled` | `retrieval.embedding.connectionSchemaIndexingEnabled` | Copy the value as it is. |
| `retrieval.llm.apiKey` | `LLM_API_KEY` | `PUBLISHER_RETRIEVAL_LLM_API_KEY` | none | `retrieval.llm.apiKey` | Copy the value as it is. |

<!-- settings-migration:renamed:end -->

## Verify

On a target of 0.18.7 or later, and with the user's agreement, run the target release with `--check` and the changed configuration (`--config <file>` when the file is not in the working directory). It binds no port, but it loads every package. Its startup output has no deprecation warning naming a setting, and it does not fail on a conflict between two names.

On a target before 0.18.7, `--check` does not exist: an older release ignores it and starts a normal server. Verify there by reading the changed files: no old name is left in scope.

## More

[Configuration reference](https://github.com/malloydata/publisher/blob/main/docs/configuration.md#environment-variables--cli-flags), which lists every setting with its derived and deprecated names.
