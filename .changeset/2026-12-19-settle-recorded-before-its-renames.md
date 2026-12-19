---
"@malloy-publisher/server": patch
---

A settle stopped between its two renames no longer leaves a table's name empty

Settling a swap cut short over a build no manifest committed takes two renames: the cut build is parked under the settling run's scratch name, then the backup is renamed back. A server that stopped between them left the served name empty, with nothing recorded to finish it, so queries on the table failed until an operator repaired it. The settle now records both names on its target before the first rename, and the first load or run after the boot finishes it (the backup back under the name, the parked copy dropped) or, when the backup is gone, puts the parked copy back. Either kind of run, standalone or host-instructed, is finished. Additive: no store migration, and `get-materialization` answers the target `swapping` while the settle is under way, with both names in `owes`. Only swaps that rename aside are affected (BigQuery, Snowflake, MySQL, Trino, Databricks, SQL Server). See [docs/local-state.md](docs/local-state.md#a-settle-stopped-between-its-two-renames).
