---
"@malloy-publisher/server": patch
---

The standalone scheduler starts at most 4 scheduled runs at once

**The scheduler caps the runs it has in flight** at `materialization.schedulerMaxRuns` (default `4`, `0` for no cap), across the whole server. Before, every schedule that came due started its build at once: a catch-up after a long outage, or every package on the same `0 * * * *`, started them all together, and on a Postgres or SQL Server connection the builds past its `build` pool failed. A schedule due at the cap now stays due and fires, most overdue first, as runs settle; an occurrence that passes while it waits is coalesced into that one fire. Only scheduled runs count: a run started through the API, the CLI or a host is never held back. This changes when a scheduled run starts, never what it builds. See [materialization.md](docs/materialization.md#the-standalone-scheduler).

**A build queued behind a Postgres or SQL Server connection's other builds waits for them.** A materialization or extract build's statement that found its connection's `build` pool full (`sessions.buildPoolSize`, default 2) waited the interactive `sessions.waitMs`, 10 s, then failed `CONNECTION_POOL_EXHAUSTED`: the third build at once on one connection failed whenever the first two ran longer. It now waits as long as a build statement may run (`sessions.buildStatementTimeoutMs`, 60 min by default) and starts when one of them finishes. See [database-sessions.md](docs/database-sessions.md#3-per-connection-pools).

**A stuck schedule is reported.** When one run holds a schedule's slot through two of its cron's occurrences and has not settled, the scheduler logs `materialization.schedule.stuck` once, with the run's id and how long it has run, and counts it on the new `publisher_materialization_schedules{state="stuck"}` gauge. Nothing is stopped; `materialization.schedule.unstuck` follows when the run settles.

**An optional whole-run deadline.** `materialization.runTimeoutSeconds` (default `0`, off) stops any materialization run, scheduled or not, still running after that many seconds. It records `FAILED` with `metadata.errorCode: "RUN_TIMED_OUT"`, `metadata.timedOut: true` and `errorRetryable: false`, and logs `materialization.run.timed_out`; a scheduled run's retry is its next occurrence. Leave it off unless a build that never ends is a real risk: a legitimately long build is stopped too.

**A schedule that keeps failing is reported.** After three of a schedule's fires fail in a row (a run that ended `FAILED` or timed out, or a create refused for good), the scheduler logs `materialization.schedule.failing` once, with the last run's id and error code, and counts it on `publisher_materialization_schedules{state="failing"}`. It keeps firing on its cron; `materialization.schedule.recovered` follows the next run that commits.
