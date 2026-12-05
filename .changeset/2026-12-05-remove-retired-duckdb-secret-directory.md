---
"@malloy-publisher/server": patch
---

The retired shared DuckDB secret directory is deleted at startup

**[change] At startup, Publisher deletes `publisher-duckdb/no-persistent-secrets` under the DuckDB temp directory (`PUBLISHER_DUCKDB_TEMP_DIRECTORY`, or the system temp directory).** Earlier versions kept secrets that a connection's `setupSQL` created there, and nothing reads that directory any more. The cleanup is best effort. It removes only that exact path, and only when it is a real directory owned by the server's user, never a symlink. It logs one line when the directory exists and never fails startup. On Windows it leaves the directory in place; delete it by hand.
