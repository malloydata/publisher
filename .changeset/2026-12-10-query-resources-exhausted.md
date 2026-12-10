---
"@malloy-publisher/server": patch
---

A query DuckDB cannot fit in memory answers 503 `QUERY_RESOURCES_EXHAUSTED`, not 400

A query that ran out of DuckDB's memory, or that had to spill to disk and could not, used to answer 400 `Query execution failed`, which told the caller to fix a query that was fine. It now answers 503 with `reason: QUERY_RESOURCES_EXHAUSTED` and a message that names the fix: raise `PUBLISHER_DUCKDB_MEMORY_LIMIT`, or narrow the query.

A package's sandboxed DuckDB cannot spill at all today: Malloy's `sandboxed` policy forces `temp_file_encryption`, and the sandbox cannot load the crypto module that writes an encrypted temp file, so any query that outgrows `PUBLISHER_DUCKDB_MEMORY_LIMIT` fails with DuckDB's "read-only crypto module" error. That error is now read as this 503, and a materialization build that hits it is marked retryable like any other out-of-memory build.
