---
"@malloy-publisher/server": patch
---

A run whose manifest load did not take says what is served, without contradicting itself

**[fix] The `error` of a run that settles "Built, but not served (bind)" is accurate.** It said "the run's database tables are served and its stored ones are not", which names the same tables twice; it now says the run's database tables are served and its extracts' tables are not. A run of a package or version a host owns (bound to a host manifest, or bound or built by a host), which serves none of the run's tables, no longer has that sentence appended after an error that says its tables are not served. `autoLoadStep` is still `bind` for those runs. **What to do:** nothing; a host or script that matched the old sentence should match the step instead.
