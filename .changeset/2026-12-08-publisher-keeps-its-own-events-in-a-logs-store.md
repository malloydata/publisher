---
"@malloy-publisher/server": patch
---

Publisher keeps its own events in a local logs store, served as the built-in `logs` environment

Publisher now writes one row per query, per MCP tool call, and per materialization build and run to `publisher_data/logs/logs.duckdb` under the server root. A query row is the access record, without `#(secure)` given values and with the error's quoted literals and numbers replaced by `?`. A tool call row holds the tool's arguments, so it records what users searched for and the queries agents wrote; given and filter values in them are replaced by `?`. Rows older than 30 days are deleted (`PUBLISHER_LOGS_RETENTION_DAYS`).

A built-in `logs` environment serves the store, with a bundled `logs` package whose `queries`, `tool_calls`, `builds` and `build_runs` sources answer questions such as which sources are slowest. A `publisher.config.json` that already declares an environment named `logs` keeps it: the built-in environment is then off, nothing is stored, and a startup warning says to rename yours to get the store.

Each event is also an OpenTelemetry log record, so a collector set with `OTEL_EXPORTER_OTLP_ENDPOINT` receives them too. Without a collector, Publisher no longer tries to send spans to `localhost:4318`.

To turn it off, set `PUBLISHER_LOGS_ENABLED=false` (or `--no-logs-enabled`); the Docker image does. `PUBLISHER_LOGS_TOOL_ARGUMENTS_ENABLED=false` keeps tool calls without their arguments, and `PUBLISHER_LOGS_PACKAGE_ENABLED=false` keeps the store without the package. Anyone who can reach the server can read the `logs` environment, so behind a gateway route it to operators only. See [docs/local-state.md](docs/local-state.md#the-logs-store).
