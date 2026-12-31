---
id: package-unload-while-serving
tags: lifecycle
package: puw
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Deleting a package while it serves from its table stops serving

A package materialized and serving from its tables is deleted (`DELETE
/packages/:pkg`). It must unload: the package no longer resolves and queries
against it are refused. (The stored table is orchestrator-owned; a package
unload stops *serving* — it is not a garbage-collect of the stored data.)

## Publisher

## Data orders_pg.puw_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-02      | 25         |

## Model puw.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.puw_orders')

#(materialize) name="puw_daily"
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}
```

## Publish

expect binding: daily -> orders_pg

## Query rollup

Serving from its table.

```malloy
run: daily -> { select: order_date, total_amount; order_by: order_date asc }
```

Expect:

| order_date | total_amount |
| ---------- | ------------ |
| 2026-01-01 | 100          |
| 2026-01-02 | 25           |

## Delete puw

The package is unloaded and removed from the serving set.

## Query rollup (again, refused)

The package no longer resolves, so the query is refused.
