---
"@malloy-publisher/server": minor
---

Database client trace spans carry no SQL statement text unless enabled. To keep it, set `tracing.sqlStatementsEnabled` (`PUBLISHER_TRACING_SQL_STATEMENTS_ENABLED=true`).

Spans from OpenTelemetry's database client instrumentations (`pg`, `mysql2`, `tedious` and the others in the auto set) no longer export the statement they ran: `db.query.text` and the older `db.statement` are dropped before a span leaves the process, a failed statement's error text is reduced to the error's code (a driver's message can quote the statement's values), and the span's name is cut to the SQL operation. Query parameter values are never exported. A new boolean setting, `tracing.sqlStatementsEnabled` (`PUBLISHER_TRACING_SQL_STATEMENTS_ENABLED`, `--tracing-sql-statements-enabled`, default `false`), keeps the statement and the driver's error text, with credentials masked as a log line's are. The error text any other span records is masked as a log line's is. This only matters with `OTEL_EXPORTER_OTLP_ENDPOINT` set. See [docs/configuration.md](docs/configuration.md#core-operation-metrics-logs-and-traces) and [docs/upgrading-to-0.29.md](docs/upgrading-to-0.29.md).
