---
"@malloy-publisher/server": patch
---

A connection test no longer waits behind catalog reads, and one that finds the database busy says so

**[fix] `POST /connections/test` runs in the `query` session lane, not the `metadata` lane.** A test is someone waiting on an answer, and it takes none of the catalog locks the `metadata` limit protects, but it queued behind the schema reads of package loads and builds: with two of those holding the database's catalog slots, a test waited `sessions.waitMs` and failed. It now shares the `query` lane with queries. On SQL Server `sessions.metadataStatementTimeoutMs` still bounds it; a Postgres test runs under the connection's own `statementTimeoutMilliseconds` only. Its session counts under the `query` lane in `publisher_db_sessions_exhausted_total` and the session wait histogram.

**[feature] A test that finds the database with no free session answers `reason: "CONNECTION_POOL_EXHAUSTED"`.** The response is still `200` with `status: "failed"` and the same message, but `ConnectionStatus.reason` now tells a client the database was busy and the credentials were never tried, instead of leaving it to read the message. A failed test with no `reason` is not thereby a credentials failure. The v1 `ConnectionTestResult.error.reason` enum names it too.

**[feature] The `Database sessions exhausted` log names who holds the sessions.** The record gains `path`, `ahead` (the waiters queued ahead in its lane, by path), `holders` (the 10 longest-held sessions: lane, path, connection, `heldMs`) and `holdersOmitted`. The 503 body's `pool` is unchanged. **What to do:** nothing.

Part of #2584
