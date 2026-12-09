---
"@malloy-publisher/server": patch
---

A clean stop closes publisher.db, and a boot says when the previous process did not

**A clean stop now closes `publisher.db` last, which checkpoints it.** Until now nothing checkpointed the store, not even a SIGTERM that drained and exited, so every commit lived only in `publisher.db.wal`. A copy or backup that took `publisher.db` alone restored an empty server, and every restart replayed the whole log (#2345). Shutdown now closes the store after the listeners, the package-load pool and the pending access records, just before the logger. The close lets a statement in flight finish and checkpoints with a statement, so its bound applies to the checkpoint too; shutdown exits without it after 10 seconds (`store_close_timeout`) or on an error (`store_close_failed`), both at `warn`.

**A boot that finds the previous process's write-ahead log says so.** It logs `store_not_closed` at `warn` and counts `publisher_store_opens_total{previous_close="unclean"}`, beside `none` (a new store) and `no_wal` (no log beside it). `no_wal` is not proof of a checkpoint: a closed store and a copy that took `publisher.db` without the log it still needed look the same. The log is still replayed, as before. **What to do:** give the orchestrator's grace period room for the whole shutdown: the drain, plus the graceful-close wait, plus 30 seconds (up to 10 for the package-load workers, up to 2 for access records, up to 10 for the store, and a margin), plus the OTLP export timeout when a collector is configured. A root on a volume that outlives the container then reopens checkpointed after a planned restart. An `unclean` open after a planned restart means shutdown is not reaching the close.
