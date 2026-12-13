---
"@malloy-publisher/server": patch
---

A DuckDB connection whose `setupSQL` leaves a transaction open is refused

**Who is affected:** deployments that set `PUBLISHER_ALLOW_DUCKDB_SETUP_SQL` and have a DuckDB connection whose `setupSQL` runs `BEGIN` without a matching `COMMIT` or `ROLLBACK`. The connection now fails to open with `The setupSQL of DuckDB connection "<name>" leaves a transaction open`, instead of holding the transaction for its whole life. On DuckDB 1.5, closing a connection with a transaction open over a Postgres-backed catalog whose session has died aborts the server process (duckdb/duckdb-postgres#684). End every transaction the `setupSQL` begins.
