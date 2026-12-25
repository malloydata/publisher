---
"@malloy-publisher/server": minor
---

A `/metrics` scrape no longer stops the server under Bun, and four `v8js_memory_heap_*` series are gone there

With many packages loaded, every request waited while `/metrics` was read under Bun, which the Docker image and `bun run start` run. The pause grew with the JS heap: about 0.2 s at 300 MiB, 0.5 s at 700 MiB and 0.9 s at 1.3 GiB, longer with many small objects. OpenTelemetry's runtime instrumentation asked for the size of each heap space, and Bun counts every live object to answer.

Publisher no longer asks under Bun, so these four series are gone there: `v8js_memory_heap_used`, `v8js_memory_heap_space_size`, `v8js_memory_heap_space_available_size` and `v8js_memory_heap_space_physical_size`. For the main thread's heap in use, read `publisher_heap_used_bytes` less `publisher_load_worker_heap_used_bytes`. The other three have no replacement; Bun reported one number for the whole heap in them, and 0 for every other space. The `nodejs_eventloop_*` series stay.

Nothing changes under Node (`npx`), where the same question costs almost nothing. If you set `OTEL_NODE_DISABLED_INSTRUMENTATIONS=runtime-node` to avoid the pause, you can remove it.
