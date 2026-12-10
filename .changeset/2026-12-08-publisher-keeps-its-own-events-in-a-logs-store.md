---
"@malloy-publisher/server": patch
---

Publisher can keep its own events in a local logs store, served as the built-in `logs` environment

The store is off by default. With `PUBLISHER_LOGS_ENABLED=true` (or `--logs-enabled`), Publisher writes one row per query, per MCP tool call, and per materialization build and run to `publisher_data/logs/logs.duckdb` under the server root. A query row is the access record, without `#(secure)` given values and without the error's message: the `error` column holds the error's code, which the access record now also carries as `errorCode`. A tool call row holds the tool's arguments, so it records what users searched for and the queries agents wrote; given and filter values in them are replaced by `?`. Rows older than 30 days are deleted (`PUBLISHER_LOGS_RETENTION_DAYS`).

A built-in `logs` environment serves the store, with a bundled `logs` package whose `queries`, `tool_calls`, `builds` and `build_runs` sources answer questions such as which sources are slowest. Anyone who can reach the server can read it, over REST and over MCP, so turn it on only where every caller may see every environment's activity. An environment of your own named `logs` keeps it, whether `publisher.config.json` declares it or it was created over the API: the built-in environment is then off, nothing is stored, and a startup warning says so.

Each event is also an OpenTelemetry log record, sent to a collector set with `OTEL_EXPORTER_OTLP_ENDPOINT` whether the store is on or off. With the store off, a tool call's record carries no arguments. Without a collector, Publisher no longer tries to send spans to `localhost:4318`. `PUBLISHER_LOGS_TOOL_ARGUMENTS_ENABLED=false` keeps tool calls without their arguments, and `PUBLISHER_LOGS_PACKAGE_ENABLED=false` keeps the store without the package. See [docs/local-state.md](docs/local-state.md#the-logs-store).
