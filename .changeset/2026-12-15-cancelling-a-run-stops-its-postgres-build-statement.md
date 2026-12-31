---
"@malloy-publisher/server": patch
---

Cancelling a materialization run, or deleting its package, stops its Postgres build statement and frees its session

**[fix] A stopped or retired run's Postgres build statement no longer runs on.** The build's `CREATE TABLE ... AS` and an incremental delta's script kept running on the database after the run was cancelled or its package deleted, holding their session until they finished or `sessions.buildStatementTimeoutMs` (60 minutes by default) ended them. A few cancelled long builds could use up the per-database session cap and fail later work with `ConnectionPoolExhaustedError`. The session broker now cancels the statement on the database and closes its session when the run's signal aborts; the build's cleanup (dropping its staging table, the rollback) still runs on a fresh session, and the previous table is untouched. **What to do:** nothing.

Covers #2578
