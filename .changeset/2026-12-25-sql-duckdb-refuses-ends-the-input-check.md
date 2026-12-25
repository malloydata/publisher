---
"@malloy-publisher/server": patch
---

A source whose `.sql()` DuckDB refuses says so

A published version whose DuckDB `.sql()` does not parse, or uses a function DuckDB does not have or that does not take a column's type, answers 409 `SOURCE_REFUSED` with the new finding `load-sql-refused`, which carries DuckDB's error and says to change the SQL and publish the package again. Before, its input check never ended: it reported `load-check-incomplete`, and a source waiting for that check told callers to retry. An error of the connection, the network, a lock, a timeout or memory is retried as before.
