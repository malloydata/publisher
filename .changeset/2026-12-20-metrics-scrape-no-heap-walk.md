---
"@malloy-publisher/server": patch
---

A `/metrics` scrape no longer stalls the server under Bun at a large heap

`publisher_heap_size_limit_bytes` and `publisher_heap_used_bytes` no longer call `v8.getHeapStatistics()` at each scrape. Under Bun that call counts every live object on the main thread, so each scrape blocked every request for a time that grew with the heap, about 0.6 s per call at a 1.3 GiB heap. The ceiling is now read once at startup, and the heap in use comes from `process.memoryUsage().heapUsed`. Both series keep their names; `publisher_heap_used_bytes` under Bun now reports the runtime's own heap-in-use figure, about 5% below the old one at a large heap. The memory governor reads the heap the same way.

`/status` also no longer scans every loaded version once per package, so its cost grows with the number of packages rather than with packages times loaded versions.
