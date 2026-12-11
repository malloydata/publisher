---
"@malloy-publisher/server": patch
---

A memory governor stuck on native memory reports unready, then restarts

**Who is affected:** deployments that set `PUBLISHER_MEMORY_MAX_BYTES`. When RSS crossed the governor's high-water mark because of native memory (DuckDB's buffers and allocator) rather than the JS heap, refusing work freed nothing, and the pod answered every query and load `503` for good. Now, once back-pressure has held for `PUBLISHER_MEMORY_STUCK_READINESS_AFTER_MS` (default 10 minutes) with native memory outweighing the heap, nothing in flight and RSS not falling, `/health/readiness` answers `503` with `reason: MEMORY_STUCK` so the orchestrator routes elsewhere, and a warning logs RSS, heap, native and the open DuckDB instances by owner. Still stuck `PUBLISHER_MEMORY_STUCK_EXIT_AFTER_MS` later (default 20 minutes), the process logs an error and exits with code `1` so it is restarted. `0` turns either off. New gauges `publisher_memory_native_bytes`, `publisher_memory_pressure_source{source}` and `publisher_memory_stuck` say which memory crossed the mark; alert on the last. See [deployment.md](docs/deployment.md#a-memory-governor-stuck-on-native-memory).
