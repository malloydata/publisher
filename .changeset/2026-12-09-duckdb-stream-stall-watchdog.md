---
"@malloy-publisher/server": patch
---

A stalled DuckDB stream is interrupted and fails retryably instead of hanging its connection

DuckDB 1.5.5 can spin forever inside a streaming fetch, rarely (measured at about 2 in 12,000 streams of 300,000 rows under a 1-CPU quota, none at 4 CPUs). The stuck statement held its connection, so every later statement on it queued behind it: a raw SQL query, an extract build staging a DuckDB origin, a build's read. Now a fetch that returns no rows for `duckdb.streamStallTimeoutMs` (`PUBLISHER_DUCKDB_STREAM_STALL_TIMEOUT_MS`, default 10 minutes, `0` turns it off) interrupts its statement, which fails with a 503 and the new reason `DUCKDB_STREAM_STALLED` (`Retry-After: 5`), and a build reports it `retryable`. The connection serves the next statement. DuckDB honours the interrupt only in its simple stream buffer, which every stream uses at one DuckDB thread (the default on a one-CPU host); a stream through its order-preserving batched buffer, possible at more threads, is not protected until an upstream DuckDB fix. Each fetch is timed on its own, so a slow stream that keeps returning rows is not cut; the default is generous because a selective scan of a large remote table can go minutes between rows.
