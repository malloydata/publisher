---
"@malloy-publisher/server": patch
---

A settle stopped between its two renames no longer leaves a table's name empty

Settling a swap cut short over a build no manifest committed takes two renames: the cut build is parked under the settling run's scratch name, then the backup is renamed back. A host's re-send that stopped between them left the served name empty, with nothing recorded to finish it, so queries on the table failed until the host re-sent the build again or an operator repaired it (a standalone run's own repair already recovered). The settle now records both names on its target before the first rename, and the first load or run after the boot finishes it: the backup back under the name, the parked copy dropped. If the backup is gone (another actor took it), the name is left for the next build of the table to fill, and the parked copy is dropped after it. Either kind of run, standalone or host-instructed, is finished. Additive: no store migration, and `get-materialization` answers the target `swapping` while the settle is under way, with both names in `owes`. Rolling back to 0.28.0 before the first load after such a crash leaves the settle unfinished. Only swaps that rename aside are affected (BigQuery, Snowflake, MySQL, Trino, Databricks, SQL Server). See [docs/local-state.md](docs/local-state.md#a-settle-stopped-between-its-two-renames).
