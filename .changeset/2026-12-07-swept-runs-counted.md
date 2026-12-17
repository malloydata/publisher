---
"@malloy-publisher/server": patch
---

A run the lease or restart sweep fails is counted as `swept`

**[change] `publisher_materialization_runs_total` and `publisher_materialization_run_duration_ms` gain the `outcome` value `swept`.** A run no process is running, because its lease lapsed or a restart interrupted it, is failed by a sweep. It was recorded FAILED but never counted, and logged no `materialization.run.finished`. It now counts once, under its record's `mode`, and logs `materialization.run.finished` at warn with `outcome: "swept"`. A run the startup sweep fails is counted once the materialization service starts. **What to do:** a dashboard or alert that sums every `outcome` now includes swept runs; filter `outcome!="swept"` to keep the old total. The swept run's tables are still left in place, as before.
