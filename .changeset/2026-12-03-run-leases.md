---
"@malloy-publisher/server": patch
---

A run left without a live owner no longer holds its slot until a restart

**[fix] A materialization run holds a lease, and a run left without a live owner is failed without a restart.** A run's slot (its package, or its version) was freed only by the run settling or by the sweep at store open, so when that sweep failed, or a run's process could no longer renew it, every later create answered `409 MATERIALIZATION_CONFLICT` until a restart. Now a running run renews a lease (`<hostname>:<pid>:<bootId>`) every 30 seconds, valid for 2 minutes, and a sweep every 30 seconds fails (`FAILED`) any run whose lease lapsed, which frees its slot. Until the open-time sweep has succeeded once, each tick retries it instead. The open-time sweep itself now spares a run whose unexpired lease is held by another host or by a live process of this host; a run written by an earlier release (no lease) is failed at open as before.

A stop still aborts the run, which records `CANCELLED` itself as it unwinds, and the run keeps its slot until then: a statement already in the warehouse runs to completion, so freeing the slot earlier could let a second build share its staging tables. A stopped run that has not unwound after 10 seconds is now logged.

No API response changes. `publisher.db` gains two nullable columns on `materializations` (`lease_owner`, `lease_expires_at`) in migration 0020, which the previous release can read: it opens the store and ignores them.
