---
"@malloy-publisher/server": patch
---

An extract plan waits two minutes at most, in all, for databases that do not answer

Each wait for such a database ended after 30 seconds, but every extract that reads it added waits of its own, so the plan of a package with several took many minutes. No new build of an extract could start until then, and some readers got a 503 `BUILD_PLAN_REFRESHING`. Now a plan's waits for databases that do not answer come to two minutes at most. An extract that was not planned for this reason is tried again, and a database that did not answer does not hold up the extracts of the others for long. Time that a database takes to answer does not count ([#3335](https://github.com/malloydata/publisher/issues/3335)).
