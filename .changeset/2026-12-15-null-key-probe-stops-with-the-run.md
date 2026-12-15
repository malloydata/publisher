---
"@malloy-publisher/server": patch
---

A stopped incremental merge's null-key read stops with the run

On a dialect whose MERGE cannot check its keys inside the statement (SQL Server), an incremental merge first reads its delta's range for a NULL merge key. That read now runs under the run's signal, like the other reads before the delta, so stopping the run, or deleting its package, cancels it on the database and frees its session instead of leaving it to finish. Nothing to do.
