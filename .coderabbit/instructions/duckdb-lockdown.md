---
id: duckdb-lockdown
paths:
  - "packages/server/src/service/duckdb_*.ts"
  - "packages/server/src/service/dialects/**"
  - "packages/server/src/service/catalog_admin.ts"
  - "packages/server/src/service/connection.ts"
  - "packages/server/src/service/materialization/run/**"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

Caller SQL and model text run in DuckDB. Flag a `DuckDBConnection`, `ATTACH`, `LOAD`, `INSTALL` or
`CREATE SECRET` outside the lockdown options in `duckdb_lockdown.ts`, and a capability set in
`setupSQL` instead of the normalized options.
