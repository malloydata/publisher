---
"@malloy-publisher/server": minor
---

A published version compiles and plans from its input contract, with its database down

**To upgrade:**

1. **Publish a new version to use a new or retyped column.** With `refuseOnDrift` off, a published version compiled against the live tables. It now compiles from its input contract like any other, and the setting only stops refusals: until you publish a new version, a source over a column whose type changed answers with the old type.
2. **If a `#(materialize)` table's schema does not exist, create it, then build again.** The same goes for a BigQuery build that reads two locations: move the dataset, then build again. Either was refused at each load, under `refusedSources` with the reason `container_not_found` or `cross_connection_location`. Now the publish warns with that reason, the source stays in the build plan, and its build fails. So does the build of an `#(extract)` that reads it: its readers answer 409 with the finding `load-table-unbuilt` (it was `extract-upstream-refused`), never the origin's rows. No reload is needed.

A published version's input contract now holds every reading its compile and its build plan need, so loading a version whose contract is complete opens no connection to compile: a restart while a database is down serves the version's models, and only the check of its inputs reports the outage. The served copy that answers from stored tables, and the readers of an extract, compile from the contract too. A contract captured by an earlier release is completed by its next load, once; one a host keeps is completed only by its host. When a table's column types cannot be read at the publish, the publish succeeds with the package warning `upstream-types-unread`, which names the table. `--check` reports it too, so with `--check-fail-on-warnings` a check that passed before exits 1 when its login cannot read a table's column types.

**An incremental table over a retyped column is rebuilt in full.** The table's address now comes from the types the version was published with, so a retyped upstream column no longer moves it. Each refresh compares the live types with those the table's last full build read, and rebuilds in full when they differ. Outside DuckDB, some retypes of an `.sql()` source's output are not seen: a change of precision on Postgres, on BigQuery a change between `NUMERIC`, `BIGNUMERIC` and `FLOAT64`, on Snowflake a change from a `NUMBER` with a scale to `FLOAT` or from `TIMESTAMP_NTZ` to `TIMESTAMP_LTZ`, and on both a change of scale or of a type inside an array, struct, object or map (`INT64` to `NUMERIC` is seen). After one the table can hold rows from before and after the change: rebuild it with `malloy-pub materialize --reseed`. A table with no such record (one over `.sql()` or a raw SQL expression, built before this release) is rebuilt in full once, so the first refresh after the upgrade can take as long as a full build.

**For hosts,** a ledger entry gains an optional `upstreamTypes`: the column types its table's last full build read. Keep returning each ledger entry whole. If the value is missing, the table is rebuilt in full once. A contract's machine form gains an optional `upstreamSchemas`; store the contract whole, as before.

See [docs/inputs.md](docs/inputs.md) and [docs/materialization.md](docs/materialization.md).
