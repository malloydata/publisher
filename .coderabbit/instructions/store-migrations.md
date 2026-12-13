---
id: store-migrations
paths:
  - "packages/server/src/storage/migrations/**"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

Forward-only (docs/migrations.md). Flag an edit to a shipped migration (every store that applied it
refuses to start with PUBLISHER_STORE_MIGRATION_CHANGED), and `compatibleWithPrior: true` on a
change the previous release cannot read and write: a rename, a dropped or retyped column it reads, a
column it must write. `guards.ts` is frozen; DuckDB's `ADD COLUMN` takes no constraint.
