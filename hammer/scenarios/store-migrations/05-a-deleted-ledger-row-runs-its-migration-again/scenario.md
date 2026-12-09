---
id: deleted-ledger-row
tags: store-migrations, durability
package: mig
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A migration missing from the ledger runs again, changing only what the store lacks

A migration is idempotent where a store may already hold it. With its ledger row
gone, the next boot runs it again (a no-op on this store), records it, and
serves as before.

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

## Store the last migration's row deleted

```sql
DELETE FROM schema_migrations WHERE version = 21
```

## Ledger

count: 20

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

## Ledger

count: all

Expect:

| version | name                         | checksum     |
| ------- | ---------------------------- | ------------ |
| 19      | versions_restore_status      | this release |
| 20      | materialization_leases       | this release |
| 21      | incremental_ledger_mark_rule | this release |
| 22      | versions_column_record       | this release |
