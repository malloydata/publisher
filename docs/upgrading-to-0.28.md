<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.28

0.28.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 1. Package authors (models)

Nothing yet.

## 2. API clients and hosts

| Situation                                     | 0.27.x              | 0.28.0                                                                                                                                                                                                                                                                                       | What to do                                                                         |
| --------------------------------------------- | ------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------- |
| A materialization run's `metadata.errorCode`  | No `RUN_TIMED_OUT`  | `RUN_TIMED_OUT`, with `metadata.timedOut: true` and `errorRetryable: false`, on a run stopped by `materialization.runTimeoutSeconds`; only when an operator sets it                                                                                                                          | Treat it as any other failure that a retry does not help                           |
| A package read, `GET /status` or `get_status` | No scheduler fields | A single-package read gains `materializationSchedule` (`state`, `nextFireAt`, `lastFireAt`, `lastRunId`, `lastOutcome`, `failureStreak`, `heldBy`, `reason`) when the package declares a schedule; `/status` always carries `materializationScheduler`, `{enabled: false}` with no scheduler | Nothing; additive. A client that validates `/status` strictly allows the new field |

## 3. Operators

| Situation                                                                                                         | 0.27.x                                                                                   | 0.28.0                                                                                                                                                                                                                                         | What to do                                                                                                                                                                              |
| ----------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The standalone scheduler with many schedules due together (a catch-up after an outage, many packages on one cron) | Every due schedule fired, up to 10 per sweep, however many runs were in flight           | At most `materialization.schedulerMaxRuns` (default 4) scheduled runs in flight, server-wide; a due schedule waits and fires, most overdue first, as runs settle. Runs started through the API, the CLI or a host are neither counted nor held | Nothing; set `materialization.schedulerMaxRuns` higher, or `0` for no cap, to start more at once                                                                                        |
| A materialization or extract build finds its Postgres or SQL Server connection's `build` pool full                | Failed `CONNECTION_POOL_EXHAUSTED` after `sessions.waitMs` (10 s)                        | Waits up to `sessions.buildStatementTimeoutMs` (60 min) for a session and starts when one frees                                                                                                                                                | Nothing; `sessions.waitMs` no longer bounds a build's wait                                                                                                                              |
| A run that never ends                                                                                             | Ran until each statement's own timeout                                                   | Unchanged by default; `materialization.runTimeoutSeconds` (new, default `0`, off) stops any run still running after that many seconds, `FAILED` with `RUN_TIMED_OUT`                                                                           | Set it only if a build that never ends is a real risk: a long legitimate build is stopped too                                                                                           |
| Watching the scheduler                                                                                            | No gauge                                                                                 | `publisher_materialization_schedules{state}` (new) counts schedules `armed`, `due`, `held`, `stuck` and `disarmed`, with `failing` overlapping them; logs `materialization.schedule.stuck`/`unstuck` and `failing`/`recovered`                 | Alert on `stuck`, `failing` or `disarmed` above 0; don't sum across `state`                                                                                                             |
| Alerts or charts on `publisher_materialization_scheduled_fires_total{outcome}`                                    | `conflict` also counted a fire held behind a running build; `fired` also counted retries | A fire held behind a run or by `materialization.schedulerMaxRuns` is `held`, once per hold; a retry is `retried`; `conflict` is only a host owning the package or a table another run writes                                                   | Move a "held behind a run" alert from `conflict` to `held` (or to `publisher_materialization_schedules{state="stuck"}`); add `retried` to a fire-rate panel that should include retries |

New settings: `materialization.schedulerMaxRuns` (`PUBLISHER_MATERIALIZATION_SCHEDULER_MAX_RUNS`,
`--materialization-scheduler-max-runs`, default `4`) and `materialization.runTimeoutSeconds`
(`PUBLISHER_MATERIALIZATION_RUN_TIMEOUT_SECONDS`, `--materialization-run-timeout-seconds`, default
`0`). See [configuration.md](configuration.md).

## 4. Check before you upgrade

- If more than 4 schedules come due together on a server running the standalone scheduler, check
  that their later starts are acceptable, or raise `materialization.schedulerMaxRuns`.
- On a server meant to schedule, `GET /api/v0/status | jq .materializationScheduler` shows
  `enabled: true`, and `schedules.disarmed` is 0, or each disarmed package's
  `materializationSchedule.reason` is expected.
