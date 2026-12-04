---
id: changed-migration-refuses-the-store
tags: store-migrations, durability
package: mig
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A store whose ledger disagrees with this release is refused, unchanged, until the row is repaired

Every boot checks each recorded migration's name and checksum against this
release's copy. A row that differs (an edited migration, or a hand edit) refuses
the store before anything is applied: the server stays up, not ready, with the
reason in /api/v0/status. Putting the row back, as docs/migrations.md describes,
makes the store serve again.

## Publisher

## Model anchor/anchor.malloy

```malloy
source: anchor is orders_pg.sql("SELECT 0 as n")
```

## Version mig@1.0.0

```malloy
source: answer is orders_pg.sql("SELECT 1 as n")
```

## Stop

## Store a recorded migration renamed

```sql
UPDATE schema_migrations SET name = 'renamed' WHERE version = 5
```

## Restart (refused)

cites: 0005_renamed, which this release names 0005_themes

## Stop

## Ledger

Expect:

| version | name    |
| ------- | ------- |
| 5       | renamed |

## Store the row put back

```sql
UPDATE schema_migrations SET name = 'themes' WHERE version = 5
```

## Restart

## Query latest

```malloy
run: answer -> { select: n }
```

Expect:

| n |
| - |
| 1 |

## Stop

## Store a checksum edited by hand

```sql
UPDATE schema_migrations SET checksum = 'hand-edited' WHERE version = 2
```

## Restart (refused)

cites: 0002_environments_packages_connections with checksum hand-edited, and this release's copy has

## Stop

## Ledger

Expect:

| version | checksum    |
| ------- | ----------- |
| 2       | hand-edited |
