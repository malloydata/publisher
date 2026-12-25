---
section: operators
breaking: yes
situation: (0.30.1) A standalone run of named sources (`sourceNames`), in a package whose other stored tables declare a freshness window
before: the run's manifest gives each table it does not touch the time of the run, so an old table counts as fresh
after: each table it does not touch keeps the time its data is as of. Some tables newly count as stale, and one past its limit answers live, or 409 `SOURCE_REFUSED` under `freshness.fallback="refuse"`, until it is built again. A time an earlier run already moved stays until then
action: schedule or run the builds of every source that declares a window, not only the ones you name
check: Look for runs that name some sources of a package whose other sources declare `freshness.window`.
---
