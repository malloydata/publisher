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
column it must write. `introspect.ts` is frozen; DuckDB's `ADD COLUMN` takes no constraint.

Also: `compatibleWithPrior` speaks only for the release immediately before; a backfill runs once, so
code that reads a backfilled column accepts what the older release still writes (usually NULL); on
DuckDB, dropping, renaming or retyping a column fails on a table with an index or foreign key, so it
is expand then contract; a new migration has a case in `migrations.spec.ts`; a changed (not added)
line in `checksums.ts` for a migration a release has shipped means a shipped migration was edited
(one not yet shipped may take a new checksum with `--rewrite`).
