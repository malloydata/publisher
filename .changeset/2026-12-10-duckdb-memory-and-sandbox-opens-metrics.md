---
"@malloy-publisher/server": patch
---

New metrics for the memory DuckDB instances hold and what opens each package sandbox

**Who is affected:** operators who size `PUBLISHER_DUCKDB_MEMORY_LIMIT` or watch a worker's memory.

**New metrics:**
- `publisher_duckdb_memory_bytes{owner}` gives the memory DuckDB's buffer manager holds in the server's open instances, by owner (`environment`, `destination`, `package`, `session`, `unscoped`). It is read from `duckdb_memory()` at most once every 10 seconds. An instance that is busy with a query is not read and counts at its last reading. An instance that attached a catalog (a DuckLake destination, for one) is never read, and an owner with no reading at all is left out rather than reported as 0.
- `publisher_duckdb_memory_unread_instances{owner}` says how many instances each read did not read, so a stale or partial sum is visible.
- `publisher_duckdb_package_sandboxes{last_query}` and `publisher_duckdb_package_sandbox_memory_bytes{last_query}` split package sandboxes by when one last served a query: `never`, `under_1h` or `over_1h`. Publisher's own reads (the load, compiles, the value index) do not count as queries.
- `publisher_duckdb_sandbox_opens_total{trigger}` counts each package sandbox that opens, by what looked it up first: `read_databases`, `named_duckdb`, `unnamed_default`, `connection_route` or `other`.

**Sizing note corrected:** package sandboxes do not multiply by `PUBLISHER_PACKAGE_LOAD_WORKERS`. Load workers open no DuckDB instance, and `publisher_duckdb_instances{owner="package"}` counts every sandbox. See the `duckdb.memoryLimit` entry in [docs/configuration.md](https://github.com/malloydata/publisher/blob/main/docs/configuration.md).

Nothing changes about when a sandbox opens or closes.
