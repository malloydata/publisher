---
id: duckdb-lockdown
paths:
  - "packages/server/src/service/duckdb_*.ts"
  - "packages/server/src/service/connections/types/**"
  - "packages/server/src/service/admin/catalog_admin.ts"
  - "packages/server/src/service/connections/connection.ts"
  - "packages/server/src/service/materialization/run/**"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

Caller SQL and model text run in DuckDB. Flag a `DuckDBConnection`, `ATTACH`, `LOAD`, `INSTALL` or
`CREATE SECRET` outside the lockdown options in `duckdb_lockdown.ts`, and a capability set in
`setupSQL` instead of the normalized options.

A DuckDB instance that attached a catalog is abandoned after a fatal error, never closed (closing
can abort the process), and the abandoned ones are capped; the statement that crashed it answers 400
and is not retried, and DuckDB's error text is withheld. A new place that creates an instance or an
attach goes through the shared instance management, or the cap, the probes and `/status` are wrong
(docs/deployment.md, "Recovering from a fatal DuckDB error").
