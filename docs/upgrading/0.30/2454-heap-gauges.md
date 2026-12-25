---
section: operators
breaking: yes
situation: Alerts and dashboards on `publisher_heap_used_bytes` or `publisher_memory_native_bytes`
before: the first is the main thread's JS heap, and the second is RSS less that heap
after: both count the package-load workers' heaps as JS heap too, so the first reads higher and the second lower by that amount; the new `publisher_load_worker_heap_used_bytes` reports it
action: for the main thread's heap alone, or to compare the heap with `publisher_heap_size_limit_bytes`, subtract `publisher_load_worker_heap_used_bytes` from `publisher_heap_used_bytes`
check: Find alerts on `publisher_heap_used_bytes` and `publisher_memory_native_bytes`, and check their thresholds.
---
