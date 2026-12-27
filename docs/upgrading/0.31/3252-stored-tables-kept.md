---
section: operators
breaking: no
situation: An upgrade from 0.30.x of a server that serves stored tables
before: a stored table is found by an address that 0.30.x worked out
after: 0.31.0 works out the same address, so the tables are served without a rebuild. A real upgrade was run only with the tables on Postgres and DuckDB. For BigQuery the addresses were checked only against recorded answers, and for the other warehouses not at all
action: upgrade a copy or one server first where your tables are on another warehouse than Postgres or DuckDB
check: Run a query of a stored source after the upgrade and read `servedFrom`. It is `database` where the table is served. Where it is `null`, build the package once.
---
