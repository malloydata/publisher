---
"@malloy-publisher/server": patch
---

DuckDB secrets created by a connection's setupSQL stay with that connection

**[fix] A secret a DuckDB connection's `setupSQL` creates is now visible only to that connection (pre-existing, 0.18.14 and earlier).** A `duckdb` connection that attaches databases runs its `setupSQL` before Publisher locks it down. A `CREATE PERSISTENT SECRET` (or `CREATE SECRET … IN local_file`) there was stored in a directory every such connection on the server, and later servers on the same host, also read. Each DuckDB instance now opens with a secret directory of its own, removed when the instance closes; a process exit (a shutdown or a crash) leaves it, and nothing reads it again. A persistent secret in `setupSQL` still works for the connection that created it, for as long as that connection is open; it is no longer kept across restarts or seen by any other connection. `setupSQL` is accepted only when `PUBLISHER_ALLOW_DUCKDB_SETUP_SQL` is set.

**When you upgrade:** nothing to change. Earlier versions kept those secrets in `publisher-duckdb/no-persistent-secrets` under the DuckDB temp directory (`PUBLISHER_DUCKDB_TEMP_DIRECTORY`, or the system temp directory). Publisher no longer reads it, and deletes it at startup (on Windows, delete it by hand).
