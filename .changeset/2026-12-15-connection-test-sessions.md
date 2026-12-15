---
"@malloy-publisher/server": patch
---

A connection test no longer waits behind catalog reads, and a busy database is not reported as a failed test (0.25.4)

**Who is affected:** hosts that call `POST /connections/test` for Postgres or SQL Server connections while packages load from the same database.

- **[fix] A connection test does not queue behind catalog reads.** Its probe (`SELECT 1`) ran in the `metadata` lane, where at most 2 catalog statements run at once per database. While two schema reads held it, the test waited 10 s and answered `status: "failed"` with "…has no free database session…", which hosts read as bad credentials. The probe now has an allowance of its own, one test at a time per database, outside the metadata lane's ceiling and catalog statement limit: it takes any free session under the database's cap, leaving direct queries one slot of their floor. It still counts against the cap, `sessions.total`, `sessions.statementsPerDatabase`, the login rate and the breaker. **What to do:** nothing.
