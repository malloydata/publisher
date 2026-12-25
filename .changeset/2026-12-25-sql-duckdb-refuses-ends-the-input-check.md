---
"@malloy-publisher/server": patch
---

A source whose `.sql()` DuckDB refuses says so

A published version whose DuckDB `.sql()` does not parse, or, when it was published on 0.29.x or earlier, uses a function DuckDB 2.0 does not have or that does not take a column's type, answers 409 `SOURCE_REFUSED` with the new finding `load-sql-refused`, which says to change the SQL and publish the package again; DuckDB's error is in the server log. Before, its input check never ended: it reported `load-check-incomplete`, and a source waiting for that check told callers to retry. An error that the data made, or one of the connection, the network, a lock, a timeout or memory is retried as before.
