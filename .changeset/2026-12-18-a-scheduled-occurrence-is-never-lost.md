---
"@malloy-publisher/server": patch
---

The standalone scheduler no longer loses a scheduled occurrence

The opt-in standalone scheduler now fires every occurrence it misses at most once, as soon as it can, as [freshness Decision 8](docs/freshness.md) promises:

- **A build longer than its schedule's interval.** An occurrence that comes due while a run still holds the package's slot used to be dropped, so an hourly schedule with a 70-minute build rebuilt every other hour. It now stays due and fires once when that run settles. A run that began after the occurrence came due and committed covers it.
- **A create error that clears on its own.** A fire whose create was refused for a passing reason (a busy store, an exhausted session pool, the memory governor) used to wait a whole period for the next occurrence. It now stays due and is tried again after 1, 2, 4 … minutes, until the next occurrence takes it over. A restart that cannot read the last scheduled run at once reads it again on the next sweep instead of giving up its catch-up.
- **A run that failed retryably.** A scheduled run that ends `FAILED` with `errorRetryable: true` is now fired once more 2 minutes later, when that leaves time before the next occurrence, instead of leaving its tables stale for a whole period. A retry is never retried.

A fire refused because a host owns the package or version is now logged as `materialization.schedule.skipped` with `reason: host_owned`, warned once, instead of `reason: run_active` at every occurrence.
