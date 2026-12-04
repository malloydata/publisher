---
id: store-records-every-migration
tags: store-migrations, durability
package: mig
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A store records every migration it applies, and a restart applies none and keeps what was published

publisher.db changes shape only through recorded migrations. A first boot
applies each and records it, with this release's checksum, in
`schema_migrations`; a restart reads that ledger, applies nothing, and serves
what was published before it.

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

## Ledger

count: all

Expect:

| version | name                    | checksum     | compatible |
| ------- | ----------------------- | ------------ | ---------- |
| 1       | drop_projects_schema    | this release | true       |
| 5       | themes                  | this release | true       |
| 19      | versions_restore_status | this release | true       |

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

| version | name                    | checksum     |
| ------- | ----------------------- | ------------ |
| 19      | versions_restore_status | this release |
