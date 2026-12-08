---
"@malloy-publisher/server": patch
---

A clean stop closes publisher.db, and a boot says when the previous process did not

**A clean stop now closes `publisher.db` last, which checkpoints it.** Until now nothing checkpointed the store, not even a SIGTERM that drained and exited, so every commit lived only in `publisher.db.wal`. A copy or backup that took `publisher.db` alone restored an empty server, and every restart replayed the whole log (#2345). Shutdown now closes the store after the listeners, the package-load pool and the pending access records, just before the logger. The close lets a statement in flight finish, and shutdown exits without it after 10 seconds (`store_close_timeout`) or on an error (`store_close_failed`), both at `warn`.

**A boot that finds the previous process's write-ahead log says so.** It logs `store_not_closed` at `warn` and counts `publisher_store_opens_total{previous_close="unclean"}`, beside `none` (a new store) and `clean`. The log is still replayed, as before. **What to do:** give the orchestrator's grace period room for the close: the drain, plus the graceful-close wait, plus 10 seconds. A root on a volume that outlives the container then reopens checkpointed after a planned restart. An `unclean` open after a planned restart means shutdown is not reaching the close.
