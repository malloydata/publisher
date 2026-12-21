---
id: a-chained-build-through-an-intermediate-honours-the-parents-own-where
tags: orchestration, chained, serve-correctness
package: powi
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A chained build through an intermediate honours the parent's own `where:`

A persist source's build SQL is the persisted relation alone: an extend-block
`where:` on the source is not in its table and refines the relation when it
is read — which is why the served copy keeps it: a re-root replaces only the
declaration's base and keeps its `extend` blocks as written. `daily` is declared with
`extend { where: total_amount > 100 }`, so its stored table holds every day,
and reading `daily` means reading the filtered rows.

A chained build rebinds `daily`'s table as the parent, and must re-declare
that `where:` on the binding — otherwise `rollup_wide` (over `daily` through
the `select: *` intermediate `daily_wide`) sums unfiltered rows, and the
stored answer is wrong in a way nothing reports. The direct read is
`a-chained-build-honours-the-parents-own-where`. The right answer is 350:
2026-01-01 (150) and 2026-01-02 (200); 2026-01-03 (50) is excluded.

## Publisher

## Data orders_pg.powi_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-01      | 50         |
| 3            | 2026-01-02      | 200        |
| 4            | 2026-01-03      | 50         |

## Model powi.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.powi_orders')

#(materialize) name="powi_daily"
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
} extend {
  where: total_amount > 100
}

source: daily_wide is daily -> { select: * }

#(materialize) name="powi_rollup_wide"
source: rollup_wide is daily_wide -> {
  aggregate: grand_total is total_amount.sum()
}
```

## Publish

expect binding: daily -> orders_pg
expect binding: rollup_wide -> orders_pg
expect upstreams: rollup_wide -> reused

## Query daily

The parent, read through its own filter.

```malloy
run: daily -> { aggregate: total is total_amount.sum() }
```

Expect:

| total:num |
| --------- |
| 350       |

## Query rollup_wide

```malloy
run: rollup_wide -> { select: grand_total }
```

Expect:

| grand_total:num |
| --------------- |
| 350             |

## Mutate orders_pg.powi_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 99           | 2026-01-03      | 1000       |

## Build (orchestrated, pkg=powi)

`rollup_wide` alone, over the stored `daily`.

- rollup_wide -> powi_rollup_wide__g2 (reused)
  reference: daily

## Bind powi

## Query rollup_wide (again)

Still 350: the stored `daily` rows, filtered.

Expect:

| grand_total:num |
| --------------- |
| 350             |
