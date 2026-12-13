---
id: connections
paths:
  - "packages/server/src/service/dialects/**"
  - "packages/server/src/service/connection*.ts"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

Maps a connection's configuration onto the upstream `@malloydata/db-*` classes and adds DuckDB
attaches, DuckLake, MotherDuck and storage destinations; the driver, dialect and query execution are
upstream. Flag a connection secret that reaches a log line or an API response.
