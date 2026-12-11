---
"@malloy-publisher/server": minor
---

DuckDB memory is bounded across instances, and given back under pressure

With `duckdb.memoryLimit` unset, every DuckDB instance now opens with a `memory_limit` derived from the memory ceiling (`memory.maxBytes`, else the container's cgroup limit, else the host's memory): half of it, divided by the new `duckdb.memoryBudgetInstances` (default `8`), and never below 128 MiB. A storage destination may hold the whole half. Before, each instance sized its own limit at about 80% of the container, so a server of many packages could commit many times its memory and be OOM-killed with an idle heap. Package sandboxes, which are locked as they open, now take the limit and `duckdb.bulkDeallocationFlushThreshold` as instance options too. Once the boot load is done, the server warns when the instances' caps add up to more than the ceiling, and `/status` reports `duckdbMemoryOvercommit`. Set `duckdb.memoryLimit` to choose the limit yourself; `off` restores DuckDB's per-instance default.

The memory governor now releases memory while it refuses: it flushes DuckDB's allocator (memory every instance freed, returned to the system) and lowers and restores the limit of each idle unlocked instance, when it activates and every 30 s after; after a minute of pressure it also unloads the least recently used idle package version that is not its package's `latest`. Each release is logged and counted in `publisher_memory_releases_total{action}`. See [docs/performance.md](docs/performance.md#duckdb-memory-the-limit-and-the-process) and [docs/upgrading-to-0.24.md](docs/upgrading-to-0.24.md#defaults-that-changed).
