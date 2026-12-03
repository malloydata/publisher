---
id: newer-release-migration
tags: store-migrations, durability
package: mig
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A migration from a newer release is ignored when it says the previous release can read the store, and refuses it otherwise

A rollback leaves migrations this release does not know in the ledger. Each
says whether the release before it can still read the store
(`compatible_with_prior`). When every unknown one says yes, the store opens as
it is; when one says no, the store is refused, unchanged, with
PUBLISHER_STORE_TOO_NEW; rolling forward (here, the row removed) serves again.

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

## Store a newer release's compatible migration

```sql
INSERT INTO schema_migrations VALUES (9999, 'from_the_future', 'x', true, now())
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

## Store the same migration, now incompatible

```sql
UPDATE schema_migrations SET compatible_with_prior = false WHERE version = 9999
```

## Restart (refused)

cites: PUBLISHER_STORE_TOO_NEW

## Stop

## Store rolled forward past it

```sql
DELETE FROM schema_migrations WHERE version = 9999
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

## Ledger

count: all
