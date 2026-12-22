---
"@malloy-publisher/server": patch
---

The heap gauge counts the package-load workers' heaps, and a scrape no longer walks the heap

`publisher_heap_used_bytes` reported the main thread's JS heap alone. It now also counts the heaps of the package-load workers, and the new `publisher_load_worker_heap_used_bytes` reports that part, so the main thread's is the difference. `publisher_memory_native_bytes` leaves the workers' heaps out in the same way. When the memory governor decides that it is stuck on native memory has not changed. Under Bun, each scrape computed the figure by walking every live object on the main thread, about 50 ms for each 100 MB of heap; it now reads the engine's own count.
