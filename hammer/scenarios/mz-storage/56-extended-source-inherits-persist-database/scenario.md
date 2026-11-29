---
id: extended-source-inherits-persist-database
tags: serve-correctness, safety
package: esc
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# An extension reads the base's database table, and builds none of its own — DATABASE

The database (in-warehouse, no `storage=`) twin of `extended-source-inherits-persist`.

`daily_with_avg` extends the persisted `daily` and has no `#@ persist` of its own. Under
the persist flip (rule E1, `docs/persist-v2-native-design.md` §3.3, "An extension with no
annotation of its own … leaves the plan"), such an extension is not a build target: it is
served through its base's table, with its own refinements (the query-time average) applied
at read. So the plan holds one target, `daily` writing `esc_daily`, and the source
warehouse gets ONE table.

Both queries assert `servedFrom: database`, so the extension is proven a reader of the
base's database table on its own, not a live recompute that happens to return the same
rows. The storage-tier twin is `extended-source-inherits-persist`;
`extend-routes-to-the-base-table` proves the routing on storage by mutating the warehouse.

## Publisher

## Data orders_pg.esc_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-01      | 50         |
| 3            | 2026-01-02      | 200        |

## Model esc.malloy

A plain database `#@ persist` (no `storage=`).

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.esc_orders')

#@ persist name="esc_daily"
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

Materialize the package database (into the source warehouse).

## Query daily

```malloy
run: daily -> { select: order_date, total_amount; order_by: order_date asc }
```

servedFrom: database

Expect:

| order_date | total_amount |
| ---------- | ------------ |
| 2026-01-01 | 150          |
| 2026-01-02 | 200          |

## Query daily_with_avg

```malloy
run: daily_with_avg -> { select: order_date, total_amount, avg_order_value; order_by: order_date asc }
```

servedFrom: database

Expect:

| order_date | total_amount | avg_order_value |
| ---------- | ------------ | --------------- |
| 2026-01-01 | 150          | 75              |
| 2026-01-02 | 200          | 200             |

## Build targets

Only the base is a target. The extension has no annotation of its own, so it leaves the
plan (E1) and builds nothing: one target, one database table.

Expect:

| source | writes    |
| ------ | --------- |
| daily  | esc_daily |
