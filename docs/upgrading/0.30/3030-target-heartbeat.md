---
section: clients
breaking: no
situation: A run's `targets` on `GET …/materializations/{id}`
before: `updatedAt` moves only when a phase or a statement handle is written; there is no `startedAt`
after: each entry gains `startedAt`, when its build began, and `updatedAt` also moves every 30 seconds while the table is `building`, `built` or `swapping`: it shows that the server is alive and holds the run, not that the statement is advancing
action: nothing is required; to tell a slow build from a stopped server, read the two as [materialization.md](../../materialization.md#telling-a-slow-build-from-a-stuck-one) says
---
