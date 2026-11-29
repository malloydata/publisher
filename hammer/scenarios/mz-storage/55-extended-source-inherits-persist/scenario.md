---
id: extended-source-inherits-persist
tags: serve-correctness, safety
package: esi
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# An extension of a persisted source is a second READER of one table, not a second table

The user flow: author a persisted source `daily`, then `daily_with_avg` that extends it
to add a derived field, expecting `daily_with_avg` to READ `daily`'s materialized table
rather than re-materialize.

`daily_with_avg` has no `#@ persist` of its own. Under the persist flip (rule E1,
`docs/persist-v2-native-design.md` §3.3, "An extension with no annotation of its own
… leaves the plan"), an unannotated extension is not a build target at all: it is served
through its base's table, with its own refinements (here, the query-time average) applied
at read. It is not planned at an address of its own, so there is nothing to share and no
second table to build. An extension with its OWN `#@ persist` is query-shaped and keeps its own
table; that is `extend-persist-materializes-nothing-new`. `#@ -persist` opts a reader out
of the base's table entirely (see `opt-out-persist-recomputes`).

This scenario pins that shape from three sides: the plan holds ONE target, `daily`
writing `esi_daily`; both sources answer correctly; and both answers report
`servedFrom: storage`, so the extension is proven a second READER of the one table
rather than a live recompute. `extend-routes-to-the-base-table` corroborates the routing
from the other side, by mutating the warehouse so a routed read is distinguishable from a
live one by its rows.

## Publisher

## Data orders_pg.esi_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-01      | 50         |
| 3            | 2026-01-02      | 200        |

## Model esi.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.esi_orders')

#@ persist name="esi_daily" storage=lake
source: daily is orders -> {
  group_by: order_date
  aggregate:
    total_amount is amount.sum()
    num_orders is count()
}

source: daily_with_avg is daily extend {
  dimension: avg_order_value is total_amount / num_orders
}
```

## Publish

Materialize the package. One table is built; both sources read it.

## Query daily

`daily` serves from its materialized table.

```malloy
run: daily -> { select: order_date, total_amount; order_by: order_date asc }
```

servedFrom: storage

Expect:

| order_date | total_amount |
| ---------- | ------------ |
| 2026-01-01 | 150          |
| 2026-01-02 | 200          |

## Query daily_with_avg

`daily_with_avg` serves too — reading `daily`'s table and computing its average at
query time (not a stored column). The `servedFrom: storage` assertion is what proves
it read the table, since a live recompute returns the same rows.

```malloy
run: daily_with_avg -> { select: order_date, total_amount, avg_order_value; order_by: order_date asc }
```

servedFrom: storage

Expect:

| order_date | total_amount | avg_order_value |
| ---------- | ------------ | --------------- |
| 2026-01-01 | 150          | 75              |
| 2026-01-02 | 200          | 200             |

## Build targets

Only the base is a target. The extension has no annotation of its own, so it leaves the
plan (E1) and builds nothing: one target, one table.

Expect:

| source | writes    |
| ------ | --------- |
| daily  | esi_daily |
