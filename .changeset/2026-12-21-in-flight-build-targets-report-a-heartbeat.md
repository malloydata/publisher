---
"@malloy-publisher/server": minor
---

In-flight build targets report a lease heartbeat and a start time

Each table a materialization run builds now says when its build began and keeps showing the server is alive while it runs. On `GET …/materializations/{id}`, each entry of `targets` gains `startedAt`, written when the table first enters `building` and never changed. Its `updatedAt` now also moves on every renewal of the run's lease (every 30 seconds) while the table is `building`, `built` or `swapping`, not only on a phase change.

The renewal shows the server running the build is alive and holds the run. It does not show the warehouse statement is advancing. A table in one of those phases whose `updatedAt` is older than about 90 seconds (three missed renewals) belongs to a server that stopped renewing; a live but slow statement keeps it fresh until it ends, or until `materialization.runTimeoutSeconds` ends the run when that is set. If a client took an `updatedAt` that stood still for a stalled build, compare `startedAt` with a time limit of its own instead. See [docs/materialization.md](docs/materialization.md#telling-a-slow-build-from-a-stuck-one).

The store gains one nullable column, `materialization_targets.started_at` (migration `materialization_target_started_at`). 0.29.x opens the migrated store as it is, so a rollback needs no step.
