---
section: operators
breaking: no
situation: An upgrade from 0.30.x of a server that serves stored tables
before: a stored table is found by an address that 0.30.x worked out. 0.30.1 already gave some tables a new address, such as those whose source comes through a file that re-exports it
after: 0.31.0 works out the same address as 0.30.1 and 0.30.2, so the tables are served without a rebuild. Coming from 0.30.0, the tables that 0.30.1 gave a new address are built once more, and answered live until then, or refused with `freshness.fallback="refuse"`; the notes of 0.30.1 list them. From an earlier release, see the 0.30 guide. A real upgrade was run only with the tables on Postgres and DuckDB. For BigQuery the addresses were checked only against recorded answers, and for the other warehouses not at all
action: coming from 0.30.0, build your packages once after the upgrade. Upgrade a copy or one server first where your tables are on another warehouse than Postgres or DuckDB
check: Run a query of a stored source after the upgrade and read `servedFrom`. It is `database` where the table is served. Where it is `null`, build the package once.
---
