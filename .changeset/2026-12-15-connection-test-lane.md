---
"@malloy-publisher/server": patch
---

A connection test no longer waits behind catalog reads, and one the session broker cannot serve says so

**[fix] `POST /connections/test` runs in the `query` session lane, not the `metadata` lane.** A test is someone waiting on an answer, and it takes none of the catalog locks the `metadata` limit protects, but it queued behind the schema reads of package loads and builds: with two of those holding the database's catalog slots, a test waited `sessions.waitMs` and failed. It now shares the `query` lane with queries. A Postgres or SQL Server test that has not answered within `sessions.metadataStatementTimeoutMs` (30 s) fails, as before, and its statement is cancelled; other drivers' tests are not bounded. A test's waits and refusals count under lane `query` in `publisher_db_sessions_exhausted_total` and the session wait histogram. **What to do:** nothing.

**[feature] A test for which the session broker cannot provide a session answers `reason: "CONNECTION_POOL_EXHAUSTED"`.** The response is still `200` with `status: "failed"` and the same message, but `ConnectionStatus.reason` now tells a client that the server's session cap, login rate or a cool-down after a refused login left no session, so the credentials were not checked (it does not necessarily mean the database was full), instead of leaving it to read the message. `reason` is an open string: treat a value you do not recognize as absent. A failed test with no `reason` is not thereby a credentials failure. The v1 `ConnectionTestResult.error.reason` enum names it too. **What to do:** a client that told users to check their credentials on any failed test can read `reason` and say no session was available instead.

**[feature] The `Database sessions exhausted` log names who holds the sessions.** The record gains `path` (a test's is `test`), `ahead` (the waiters queued ahead in its lane, by path), `holders` (the 10 longest-held sessions: lane, path, connection, `heldMs`) and `holdersOmitted`. The 503 body's `pool` is unchanged. **What to do:** nothing; read these fields when a database runs out of sessions.

Part of #2584
