---
"@malloy-publisher/server": patch
---

The standalone scheduler no longer loses a scheduled occurrence

The opt-in standalone scheduler now fires every occurrence it misses at most once, as soon as it can, as [freshness Decision 8](docs/freshness.md) promises:

- **A build longer than its schedule's interval.** An occurrence that comes due while a run still holds the package's slot used to be dropped, so an hourly schedule with a 70-minute build rebuilt every other hour. It now stays due and fires once when that run settles. A run that began after the occurrence came due and committed covers it.
