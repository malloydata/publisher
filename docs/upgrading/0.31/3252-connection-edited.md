---
section: operators
breaking: yes
situation: A connection is edited while versions are served
before: each loaded version is planned again, and a run meanwhile answers 409 `BUILD_PLAN_REFRESHING`. Its stored tables go on answering
after: the stored tables of the environment's versions are bound again, and nothing is compiled. Until a version is bound, its tables on that connection are not used: a source with `freshness.fallback="refuse"` answers 503 `STORED_TABLE_UNAVAILABLE`, and any other is answered live
action: retry the 503 after its `Retry-After`; edit a connection when a short time of live answers does no harm
---
