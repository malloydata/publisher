---
"@malloy-publisher/server": patch
---

A `/metrics` scrape stalls the server for less time under Bun at a large heap

Under Bun, `v8.getHeapStatistics()` counts every live object on the main thread, so every request waits while it runs: about 0.6 s per call at a 1.3 GiB heap. `publisher_heap_size_limit_bytes` and `publisher_heap_used_bytes` called it at each scrape, twice in all. Now the ceiling is read once at startup, and the heap in use comes from `heapSize()` in `bun:jsc` under Bun (`process.memoryUsage().heapUsed` under Node), which reads the same value in a few milliseconds. Both series keep their names and meanings. The memory governor reads the heap the same way.

The stall is shorter, not gone. The OpenTelemetry runtime-node instrumentation's `v8js_memory_heap_*` metrics still call `v8.getHeapSpaceStatistics()` at each scrape, about 0.6 s at a 1.3 GiB heap under Bun. At that heap a scrape took about 1.8 s before this change and about 0.6 s after it. To end the stall, an operator can turn that instrumentation off with `OTEL_NODE_DISABLED_INSTRUMENTATIONS=runtime-node`. That also drops its `v8js_*` and `nodejs_*` series.

`/status` also no longer scans every loaded version once per package, so its cost grows with the number of packages rather than with packages times loaded versions.
