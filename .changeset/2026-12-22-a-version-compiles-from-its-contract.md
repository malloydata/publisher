---
"@malloy-publisher/server": patch
---

A published version compiles and plans from its input contract, with its database down

A published version's input contract now holds every reading its compile and its build plan need, so loading a version whose contract is complete opens no connection to compile: a restart while a database is down serves the version's models, and only the check of its inputs reports the outage. The served copy that answers from stored tables, and the readers of an extract, compile from the contract too.

**`refuseOnDrift=false` now only stops refusals.** Such a version compiled against the live tables before. It now compiles from its contract like any other, so until you publish a new version, a source over a column whose type changed answers with the old type.

**An incremental table over a retyped column is rebuilt in full.** The table's address now comes from the types the version was published with, so a retyped upstream column no longer moves it. Each refresh compares the live types with those the table's last full build read, and rebuilds in full when they differ. A table with no such record (one over `.sql()` or a raw SQL expression, built before this release) is rebuilt in full once, so the first refresh after the upgrade can take as long as a full build.

**For hosts,** a ledger entry gains an optional `upstreamTypes`: the column types its table's last full build read. Keep returning each ledger entry whole. If the value is missing, the table is rebuilt in full once. A contract's machine form gains an optional `upstreamSchemas`; store the contract whole, as before.

**A missing target schema** is now a warning when the version is published, and its build fails. The load no longer reads it.

A contract captured by an earlier release is completed by its next load, once. See [docs/inputs.md](docs/inputs.md) and [docs/materialization.md](docs/materialization.md).
