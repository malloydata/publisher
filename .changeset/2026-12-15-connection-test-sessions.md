---
"@malloy-publisher/server": patch
---

A connection test no longer waits behind catalog reads, and a busy database is not reported as a failed test (0.25.4)

**Who is affected:** hosts that call `POST /connections/test` for Postgres or SQL Server connections while packages load from the same database.

- **[fix] A connection test does not queue behind catalog reads.** Its probe (`SELECT 1`) ran in the `metadata` lane, where at most 2 catalog statements run at once per database. While two schema reads held it, the test waited 10 s and answered `status: "failed"` with "…has no free database session…", which hosts read as bad credentials. The probe now has an allowance of its own, one test at a time per database, outside the metadata lane's ceiling and catalog statement limit: it takes any free session under the database's cap, leaving direct queries one slot of their floor, and its session never counts toward the metadata lane's ceiling or floor, nor its waiters toward catalog reads' queue bound. It still counts against the cap, `sessions.total`, `sessions.statementsPerDatabase`, the login rate and the breaker. **What to do:** nothing.
- **[fix] A busy database is not reported as a failed connection test.** When this server has no free session for the test (the database's cap is full, or the breaker holds logins), `POST /connections/test` now answers `503 CONNECTION_POOL_EXHAUSTED` with the `pool` body field and a `Retry-After`, as every other route answers the session broker's refusal, where it answered `200` with `status: "failed"`. That includes a test made while the breaker holds logins after the database refused one: it answers `503` with `pool.cause: "breaker"` and a `Retry-After` of the cool-down left, at once, where it answered `200` `failed`. The message still carries "has no free database session". A wrong password or an unreachable host still answers `200` with `status: "failed"`. **What to do:** a host that shows a test's result treats the 503 as "retry after `Retry-After`", not as bad credentials. See [docs/upgrading-to-0.25.md](docs/upgrading-to-0.25.md#http-statuses-and-request-shapes).
- **[fix] The "Database sessions exhausted" log names who holds the sessions.** Each refusal's log line now carries `holders`: up to 10 of the sessions held on that database, oldest first, with each one's lane, path (what sent it, such as `schema`, `load` or `build`), connection and age in milliseconds, so an operator can see what a refused statement waited behind. No SQL text and no credential is logged, and the response's `pool` is unchanged. **What to do:** nothing.

No setting or route is added. See [docs/upgrading-to-0.25.md](docs/upgrading-to-0.25.md#http-statuses-and-request-shapes).

Covers #2589
