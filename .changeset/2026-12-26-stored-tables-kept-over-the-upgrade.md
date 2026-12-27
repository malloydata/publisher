---
"@malloy-publisher/server": patch
---

Stored tables that 0.30.x built keep their addresses, so an upgrade to 0.31.0 serves them without a rebuild. A real upgrade was run only with the tables on Postgres and DuckDB; for BigQuery the addresses were checked only against recorded answers, and for the other warehouses not at all.
