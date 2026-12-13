---
id: extend-routes-to-the-base-table
tags: serve-correctness, storage
package: erb
---

# An extension of a persisted source must route its READ to the base's table

The design intent, now that inheritance is understood to be deliberate: an
extension of a persisted source adds query-time fields and therefore must NOT get
a materialized table of its own — but it MUST be able to serve from the base's.

`extended-source-inherits-persist-database` asserts both sources answer correctly and report
`servedFrom: database`, without mutating the warehouse. This scenario mutates, so a routed
read is also distinguishable from a live recompute by its rows.

`daily` declares the persist; `daily_with_avg` extends it with a query-time average and
has no annotation of its own, so it is not a build target (rule E1,
`docs/persist-v2-native-design.md` §3.3). One table is built. Both should read it.

## Publisher

## Data orders_pg.erb_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-01      | 50         |
| 3            | 2026-01-02      | 200        |

## Model erb.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.erb_orders')

#(materialize) name="erb_daily"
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

expect binding: daily -> orders_pg

## Query daily

```malloy
run: daily -> { select: order_date, total_amount; order_by: order_date asc }
```

Expect:

| order_date | total_amount |
| ---------- | ------------ |
| 2026-01-01 | 150          |
| 2026-01-02 | 200          |

## Query daily_with_avg

The extension answers, computing its average at query time.

```malloy
run: daily_with_avg -> { select: order_date, total_amount, avg_order_value; order_by: order_date asc }
```

Expect:

| order_date | total_amount | avg_order_value |
| ---------- | ------------ | --------------- |
| 2026-01-01 | 150          | 75              |
| 2026-01-02 | 200          | 200             |

## Mutate orders_pg.erb_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 99           | 2026-01-01      | 1000       |

## SQL raw source really changed

```sql
SELECT order_date, sum(amount) AS total FROM erb_orders GROUP BY order_date ORDER BY order_date;
```

Expect:

| order_date | total:num |
| ---------- | --------- |
| 2026-01-01 | 1150      |
| 2026-01-02 | 200       |

## Query daily (again)

STALE — the declaring source keeps its routing to the stored table.

Expect:

| order_date | total_amount |
| ---------- | ------------ |
| 2026-01-01 | 150          |
| 2026-01-02 | 200          |

## Query daily_with_avg (again)

STALE — the extension reads the base's materialized table and computes its average
over the stored columns. A live recompute would read 1150 / 1 order.

Expect:

| order_date | total_amount | avg_order_value |
| ---------- | ------------ | --------------- |
| 2026-01-01 | 150          | 75              |
| 2026-01-02 | 200          | 200             |
