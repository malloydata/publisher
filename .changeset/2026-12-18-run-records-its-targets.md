---
"@malloy-publisher/server": minor
---

A run records each table it builds, phase by phase, before each warehouse step

**[breaking]** **Operators:** the run store gains a table, `materialization_targets` (store migration `0030_materialization_targets`, applied at boot on both a `publisher.db` and a catalog on Postgres). A run records there every table it means to build before it builds any, then each phase of each build (`building`, `built`, `swapping`, `swapped`, `failed`), each written before the warehouse step it guards: the staging table's first statement, the swap, a delta's script, an extract generation's write. A phase the store cannot take stops the build before its step, with the previous table still serving, so a run whose store write fails now fails the table rather than building it unrecorded. A run's rows go with its record. The migration is a new table, which 0.27.x ignores: rolling back opens the store. See [docs/local-state.md](docs/local-state.md#what-a-run-records-as-it-builds).

**Hosts:** `GET …/materializations/{materializationId}` answers `targets`, each table the run builds and how far its build got: `phase`, the `address` and `generation` it is built at, the `stagingTableName` a stored build writes before its swap, `statementHandles` (the connection its statements run on), a delta's `deltaRange`, once `swapped` its manifest `entry`, and `owes`, the tables it left in the warehouse for a later repair or re-send to settle. Additive and host-only (`x-audience: host`); a listing does not carry it, and a run recorded before 0.28.0 answers `[]`.
