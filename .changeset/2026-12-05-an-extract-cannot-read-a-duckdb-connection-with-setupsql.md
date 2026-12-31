---
"@malloy-publisher/server": patch
---

An extract cannot read a DuckDB connection that has setupSQL

**[change] An extract that reads a DuckDB connection with any `setupSQL` is refused with `extract-connection-identity-incomplete`.** An extract's table name hashes the dataset each connection it reads reaches, and a DuckDB connection's `setupSQL` is not read for that yet: any statement in it, a comment included, could change which data a name reads. This includes `setupSQL` kept only as filler, such as `SELECT 1` on a connection that reads files or URLs. The finding says `<q> reads <conn>, whose setupSQL is not read for an extract's identity yet`. Read the data through the package's built-in `duckdb` connection, or attach it with the connection's `attachedDatabases`, or extract from another connection. A DuckDB connection with no `setupSQL` keeps its extracts' table names. See [The table's name](docs/extracts.md#the-tables-name).
