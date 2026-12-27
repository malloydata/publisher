---
"@malloy-publisher/server": patch
---

See where the standalone scheduler holds every schedule

**Each package's schedule reports its state.** A single-package read (a published version's included) gains `materializationSchedule`: the cron, its `state` (`armed`, `due`, `held`, `stuck` or `disarmed`), `nextFireAt`, `lastFireAt`, `lastRunId`, `lastOutcome`, `failureStreak`, the run that holds it (`heldBy`), and why it is disarmed or held (`reason`: `invalid_policy`, `invalid_cron`, `publisher_json_unreadable`, `host_owned`, `scheduler_off`, `not_latest` or `at_capacity`). Absent when the package declares no schedule. `materialization.schedule` stays the declared cron. See [materialization.md](docs/materialization.md#the-standalone-scheduler).

**`/status` and `get_status` count the schedules by state.** `materializationScheduler` is `{enabled: false}` with no scheduler, else `{enabled, intervalMs, maxRuns, inFlight, schedules: {armed, due, held, stuck, disarmed, failing}}`. Counts only.

**A version whose `publisher.json` cannot be read is reported as disarmed** for as long as it lasts, rather than warned about once and then silent.

**Metrics.** `publisher_materialization_scheduled_fires_total{outcome}` gains `held` (an occurrence waiting for the run in its slot or the cap on runs in flight, once per hold) and `retried` (a retry of a failed run; `fired` now counts only fires on the cron, and a held fire is no longer counted `conflict`). `publisher_materialization_schedules{state}` reports `armed`, `due`, `held` and `disarmed` beside `stuck` and `failing`.
