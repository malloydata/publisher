---
"@malloy-publisher/server": patch
---

New metrics for the memory DuckDB instances hold and what opens each package sandbox

**Who is affected:** operators who size `PUBLISHER_DUCKDB_MEMORY_LIMIT` or watch a worker's memory.

**New metrics:**
- `publisher_duckdb_memory_bytes{owner}` gives the memory DuckDB's buffer manager holds in the server's open instances, by owner (`environment`, `destination`, `package`, `session`, `unscoped`). It is read from `duckdb_memory()` at most once every 10 seconds. An instance that is busy with a query is not read and counts at its last reading.
- `publisher_duckdb_package_sandboxes{queried}` and `publisher_duckdb_package_sandbox_memory_bytes{queried}` split package sandboxes into those that have served a query and those that only probed the package's data files or served compiles.
- `publisher_duckdb_sandbox_opens_total{trigger}` counts each package sandbox that opens, by what looked it up first: `read_databases`, `named_duckdb`, `unnamed_default`, `connection_route` or `other`.

**Sizing note corrected:** package sandboxes do not multiply by `PUBLISHER_PACKAGE_LOAD_WORKERS`. Load workers open no DuckDB instance, and `publisher_duckdb_instances{owner="package"}` counts every sandbox. See the `duckdb.memoryLimit` entry in [docs/configuration.md](../docs/configuration.md).

Nothing changes about when a sandbox opens or closes.
