---
"@malloy-publisher/server": minor
---

What an interrupted run left in its warehouse is repaired at the next load

The first time a package loads or runs after one of its runs was failed as interrupted, Publisher repairs what that run left, from its record of each table, before anything of it is reclaimed. A swap cut short between its two renames (BigQuery, Snowflake, MySQL, Trino, Databricks, SQL Server) no longer leaves the name empty until the next build: the previous table is put back under its name, never the cut-short build's. A build statement the dead process left running is cancelled (a Postgres backend, found by its pid, its start and its `application_name`; BigQuery jobs, by their `publisher_run` label in the connection's location; Snowflake queries, by their `QUERY_TAG`), and its staging table is dropped only once nothing is left running. Where the cancel cannot be confirmed, the staging table is kept, and the next load or run tries again. A run's targets record each Postgres backend a build statement runs on, and the run's tag, before the statement is sent. See [docs/local-state.md](docs/local-state.md#what-a-run-records-as-it-builds).
