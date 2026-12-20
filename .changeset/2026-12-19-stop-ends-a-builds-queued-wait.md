---
"@malloy-publisher/server": patch
---

A stop or the run deadline ends a build's queued wait for a database session

A run stopped, or past `materialization.runTimeoutSeconds`, while one of its build's statements waited for a `build` session (behind other builds on the same connection) kept waiting until a session came free, holding its place under the scheduler's cap. Now every statement of the build still queued when the stop lands gives up its wait at once, an extract's origin read and its attach included. Nothing already given a session is cancelled beyond what a stop cancelled before, a statement that asks after the stop (the build's cleanup, or a read between two of the build's own checks for a stop) waits as before, and once a build writes its table (the swap onto the served name, a delta's commit, an extract's commit) the reads after it finish. See `docs/database-sessions.md` §3.
