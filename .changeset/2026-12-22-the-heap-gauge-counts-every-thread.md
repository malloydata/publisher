---
"@malloy-publisher/server": minor
---

The heap gauge counts the package-load workers' heaps

`publisher_heap_used_bytes` reported the main thread's JS heap alone. It now also counts the heaps of the package-load workers, and the new `publisher_load_worker_heap_used_bytes` reports that part, so the main thread's is the difference. `publisher_memory_native_bytes` leaves the workers' heaps out in the same way. The memory governor still judges whether it is stuck on native memory by the main thread's heap alone, so there the workers' heaps count as native.

Check any alert on these two gauges when you upgrade. `publisher_heap_used_bytes` steps up by the workers' heaps (34 to 147 MiB with small and medium packages, up to 441 MiB with large ones, in our measurements) and moves as packages load, and `publisher_memory_native_bytes` steps down by the same amount. An alert on the main thread's heap, or on the heap against `publisher_heap_size_limit_bytes`, which is the main thread's ceiling alone, should subtract `publisher_load_worker_heap_used_bytes` first.
