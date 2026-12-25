---
section: operators
breaking: yes
situation: Alerts and dashboards on `v8js_memory_heap_used`, `v8js_memory_heap_space_size`, `v8js_memory_heap_space_available_size` or `v8js_memory_heap_space_physical_size`, under Bun (the Docker image, or `bun run start` from a clone)
before: `/metrics` carries the four series, and reading them stops the server at each scrape, about 0.9 s with a 1.3 GiB heap
after: the four series are gone under Bun, and a scrape no longer stops the server; under Node (`npx`) they stay
action: for the main thread's heap in use, read `publisher_heap_used_bytes` less `publisher_load_worker_heap_used_bytes`; the other three have no replacement
check: Find alerts and dashboards on `v8js_memory_heap_*` series.
---
