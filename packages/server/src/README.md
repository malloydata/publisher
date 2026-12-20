# src

## Purpose

The source of `@malloy-publisher/server`: one process that loads Malloy packages and serves them over a
REST API, a single MCP endpoint and an optional admin API. This file is the map. Each directory has
its own README with the detail; follow the links.

Publisher does not authenticate anyone. Its access controls hold only behind a gateway that does
([docs/security-posture.md](../../../docs/security-posture.md#operating-model-a-microservice-behind-your-gateway)).
The web Console is not here: it is built from `packages/app` and served by this process.

## Interface

The process starts at [`boot/server.ts`](boot/server.ts) (the `bun build` entry point in
[`../build.ts`](../build.ts), and `start:dev` in `package.json`). Nothing else in `src/` is a
public API: the HTTP and MCP surfaces are documented in
[docs/api-overview.md](../../../docs/api-overview.md) and [AGENTS.md](../../../AGENTS.md), and the
settings in [docs/configuration.md](../../../docs/configuration.md).

| Directory                                         | One line                                                                                                                          |
| ------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| [`boot/`](boot/README.md)                         | Startup: Node check, settings load, check mode, the composition root that builds every service and binds the listeners.           |
| [`routes/`](routes/README.md)                     | The Express apps (main, MCP, admin), their middleware, and the REST route tables.                                                 |
| [`controller/`](controller/README.md)             | REST request handlers: turn a parsed request into service calls and a response body.                                              |
| [`mcp/`](mcp/README.md)                           | The MCP server: tool registration, tool handlers, replies, prompts and skills.                                                    |
| [`usecases/`](usecases/README.md)                 | Operations shared by REST and MCP (running a query, connection operations), so both transports answer the same way.               |
| [`retrieval/`](retrieval/README.md)               | The `get_context` engine: per-package index, search and ranking, and the optional embedding/LLM providers.                        |
| [`service/`](service/README.md)                   | The domain: environments, packages, versions, models, connections, queries, governance, materialization, locks.                   |
| [`storage/`](storage/README.md)                   | The publisher database (DuckDB or Postgres): schema, migrations, records and the repositories the service layer persists through. |
| [`settings/`](settings/README.md)                 | The settings registry: every environment variable, flag and config-file key, read with `settings.get`.                            |
| [`deprecations/`](deprecations/README.md)         | The registry of deprecated names and behaviours, their expiry, and the usage metrics.                                             |
| [`runtime/`](runtime/README.md)                   | `publisher.js`, the browser runtime data apps load from `/sdk/publisher.js`, and its specs.                                       |
| [`malloy_behaviour/`](malloy_behaviour/README.md) | Specs only, pinning Malloy compiler behaviour the server relies on.                                                               |
| [`logs-package/`](logs-package/README.md)         | A bundled Malloy package with an HTML app for reading the server's own logs.                                                      |
| [`test_helpers/`](test_helpers/README.md)         | Shared spec fixtures and harnesses, including the conformance suite helpers.                                                      |
| `testdata/`                                       | Golden JSON files read by specs. Data, not code.                                                                                  |

## Domain model

`src/` owns no domain types of its own; [`service/`](service/README.md) does. The files at this level
are shared modules every layer imports. Most are leaves; `config.ts`, `errors.ts`,
`materialization_metrics.ts` and `utils.ts` also reach into `retrieval/` or `service/`. `api.ts`, the
API types every layer imports, is generated from `api-doc.yaml` by `bun run generate-api-types` and is
not checked in.

- **Errors:** [`errors.ts`](errors.ts) (the error classes and how each maps to an HTTP status and a
  client-safe body), [`driver_errors.ts`](driver_errors.ts), [`relation_errors.ts`](relation_errors.ts),
  [`transient_database_errors.ts`](transient_database_errors.ts), [`duckdb_fatal.ts`](duckdb_fatal.ts),
  [`error_code.ts`](error_code.ts).
- **Safety:** [`redaction.ts`](redaction.ts) (the one redactor every outgoing text passes through),
  [`path_safety.ts`](path_safety.ts) (traversal defences), [`package_relative_text.ts`](package_relative_text.ts),
  [`process_safety.ts`](process_safety.ts), [`test_seam.ts`](test_seam.ts).
- **Logging and telemetry:** [`logger.ts`](logger.ts), [`telemetry.ts`](telemetry.ts),
  [`http_metrics.ts`](http_metrics.ts), [`package_load_metrics.ts`](package_load_metrics.ts),
  [`materialization_metrics.ts`](materialization_metrics.ts),
  [`duckdb_instance_metrics.ts`](duckdb_instance_metrics.ts), [`otel_url_redaction.ts`](otel_url_redaction.ts).
- **Configuration and identity:** [`config.ts`](config.ts) (derived server settings: API roles, memory limits, retrieval config),
  [`constants.ts`](constants.ts), [`version.ts`](version.ts), [`boot_id.ts`](boot_id.ts),
  [`liveness.ts`](liveness.ts).
- **Small utilities:** [`semver.ts`](semver.ts), [`compare_text.ts`](compare_text.ts),
  [`query_param_utils.ts`](query_param_utils.ts), [`http_retry.ts`](http_retry.ts), [`utils.ts`](utils.ts).

## Architecture

How a request flows:

1. **Boot.** [`boot/server.ts`](boot/server.ts) checks the Node version, loads and installs the
   settings, and runs check mode if asked. Otherwise [`boot/main_server.ts`](boot/main_server.ts) is the
   composition root: it builds the `EnvironmentStore` (which opens storage) and every controller and
   service once, and binds the REST, MCP and (when configured) admin listeners. An admin-only role loads
   [`boot/admin_server.ts`](boot/admin_server.ts) instead.
2. **Transport.** REST requests go through [`routes/main_app.ts`](routes/main_app.ts) and
   [`routes/api.ts`](routes/api.ts) to a [`controller/`](controller/README.md). MCP requests go through
   [`routes/mcp.ts`](routes/mcp.ts) to [`mcp/server.ts`](mcp/server.ts) and a tool in
   [`mcp/tools/`](mcp/tools/README.md). Work both transports share sits in
   [`usecases/`](usecases/README.md); `get_context` calls [`retrieval/`](retrieval/README.md).
3. **Service.** Controllers, tools and use cases call into [`service/`](service/README.md), rooted at
   `EnvironmentStore` (`service/server_root/`), which holds the environments, packages and compiled
   models in memory and takes the locks.
4. **Storage.** The service layer persists through [`storage/`](storage/README.md) (`StorageManager`),
   which writes the publisher database. Queries themselves run against each package's own
   connections, not this database.

Dependencies mostly point down that list: `boot` → `routes` → `controller`/`mcp` →
`usecases`/`retrieval` → `service` → `storage`, with `settings` and the root-level modules importable
from anywhere. A few edges point up (for example `storage/` imports `service/locks` and
`service/materialization/domain` types, and `routes/` imports `boot/instrumentation`). The enforced
rules are the import-direction rules and `IMPORT_DIRECTION_ALLOWLIST` in
[`../eslint.config.mjs`](../eslint.config.mjs), pinned by [`import_direction.spec.ts`](import_direction.spec.ts).
[docs/architecture.md](../../../docs/architecture.md) is the longer account.

## Where to start reading

1. [`boot/server.ts`](boot/server.ts) — the startup sequence.
2. [`boot/main_server.ts`](boot/main_server.ts) — what gets built and how it is wired.
3. [`routes/main_app.ts`](routes/main_app.ts) — the middleware and route order.
4. [`service/README.md`](service/README.md) — the domain.
