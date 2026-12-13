---
"@malloy-publisher/server": patch
---

A query DuckDB cannot fit in memory answers 503 `QUERY_RESOURCES_EXHAUSTED`, not 400

A query that ran out of DuckDB's memory, or that had to spill to disk and could not, used to answer 400 `Query execution failed`, which told the caller to fix a query that was fine. It now answers 503 with `reason: QUERY_RESOURCES_EXHAUSTED` and a message that names the fix: narrow the query, or raise `PUBLISHER_DUCKDB_MEMORY_LIMIT` (`PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT` for a stored table's reads, when it is set).

A package's sandboxed DuckDB cannot spill at all today: Malloy's `sandboxed` policy forces `temp_file_encryption`, and the sandbox cannot load the crypto module that writes an encrypted temp file, so any query that outgrows `PUBLISHER_DUCKDB_MEMORY_LIMIT` fails with DuckDB's "read-only crypto module" error. That error is now read as this 503 when the sandbox raised it, and a materialization build that hits it is marked retryable like any other out-of-memory build. DuckDB gives the same words for an encrypted database a connection's `setupSQL` attaches, so on a connection that does not encrypt its temp files the error keeps its old answer.

Matching DuckDB's out-of-memory error is now anchored to its start, so an error that only quotes the words (a cast of a value that says "Out of Memory Error") keeps its 400, and an admin table load keeps its 500 rather than a 422 `LOAD_TOO_LARGE`.
