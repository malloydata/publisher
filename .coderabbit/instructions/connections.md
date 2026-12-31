---
id: connections
paths:
  - "packages/server/src/service/connections/types/**"
  - "packages/server/src/service/connections/connection*.ts"
  - "packages/server/src/service/materialization/run/sql/**"
  - "packages/server/src/usecases/connection*.ts"
  - "packages/server/src/service/sessions/**"
  - "packages/server/src/settings/registry/timeouts.spec.ts"
  - "packages/server/src/settings/registry/timeouts.ts"
  - "packages/server/src/service/connections/managed_catalog_scope.ts"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

Maps a connection's configuration onto the upstream `@malloydata/db-*` classes and adds DuckDB
attaches, DuckLake, MotherDuck and storage destinations; the driver, dialect and query execution are
upstream. Flag a connection secret that reaches a log line or an API response.

Credentials are write-only: a new credential field joins the withheld set and `withheldFields`
(names only), is omitted from responses rather than masked, survives a `PATCH` that leaves it out,
and never enters the configuration digest. Every Postgres statement runs on a session lent by the
broker (`service/sessions/`), which holds one budget per database; a new `pg` client or pool outside
it bypasses the cap. The documented exceptions, budgeted beside the cap, are a DuckLake catalog kept
in Postgres and the admin API's catalog lock and reads (docs/connections.md, "Sizing the session
budget"). DuckLake is attached lazily, never on the startup path, and a `managed` connection reads
only the schemas `managed_catalog_scope.ts` allows.
