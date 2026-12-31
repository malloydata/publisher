---
"@malloy-publisher/server": patch
---

A DuckDB session gives freed memory back to the operating system, so a large admin table load no longer grows the process past its memory limit until the kernel kills it

`memory_limit` bounds what DuckDB holds, not what its allocator keeps after DuckDB frees it. On Linux that memory went back to the system only when one of DuckDB's worker threads went idle, or when one release passed DuckDB's 512 MiB `allocator_bulk_deallocation_flush_threshold`. An admin table load runs with one thread and so has no worker threads, and each of its statements' freed hash tables stayed resident: a keyed `replace` of millions of rows grew the process statement by statement past the pod's memory and was killed, while `duckdb_memory()` stayed under the limit.

Every DuckDB session Publisher opens through its session setup (admin loads and table PUTs, builds, storage destinations and connection sessions), and the metadata store, now sets `allocator_bulk_deallocation_flush_threshold` to 64MB, a new setting, `PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD` (`duckdb.bulkDeallocationFlushThreshold`). Package sandboxes, locked as they open, keep DuckDB's default. Measured with DuckDB 1.5.5 on Linux, a keyed replace of 8M rows into a 14M-row DuckLake table at `memory_limit` 2GB and one thread, in a 4 GiB container: killed at 4 GiB with the old threshold, finished at 2.5 GiB in the same time with 64MB. macOS and Windows use the system allocator, where it has no effect. `bun run perf:keyed-replace-memory` measures it; see [docs/performance.md](docs/performance.md#duckdb-memory-the-limit-and-the-process).
