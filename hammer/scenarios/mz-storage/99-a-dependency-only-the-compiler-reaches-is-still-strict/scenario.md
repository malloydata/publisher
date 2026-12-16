---
id: a-dependency-only-the-compiler-reaches-is-still-strict
tags: orchestration, chained, build-control, known-red
package: dcr
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A dependency only the compiler reaches is still strict

`daily` is a database persist source whose own `extend {}` joins the persisted
`counts`; `rollup` is a persist source over `daily` that reads
`c.order_count` through that join. The walk over the model stops at `daily`,
so it never names `counts`. The compiler does: `rollup`'s SQL inlines
`counts` whenever no manifest holds it.

With `daily` supplied by reference and `counts` supplied by nothing, that
inlining is a recompute of a pinned table, which no build does. The refusal
must come from what the compiler actually reaches, not from what the walk
names, and it holds with or without `strictUpstreams`.

## Publisher

## Data orders_pg.dcr_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-01      | 50         |
| 3            | 2026-01-02      | 200        |

## Model dcr.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.dcr_orders')

#@ persist name="dcr_counts"
source: counts is orders -> {
  group_by: order_date
  aggregate: order_count is count()
}

#@ persist name="dcr_daily"
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
} extend {
  join_one: c is counts on order_date = c.order_date
}

#@ persist name="dcr_rollup"
source: rollup is daily -> {
  aggregate:
    grand_total is total_amount.sum()
    orders is c.order_count.sum()
}
```

## Publish

expect binding: rollup -> orders_pg
expect upstreams: rollup -> reused

## Query rollup

```malloy
run: rollup -> { select: grand_total, orders }
```

Expect:

| grand_total:num | orders:num |
| --------------- | ---------- |
| 350             | 3          |

## Build refused (orchestrated, pkg=dcr, known-red=build refused)

`daily` by reference, `counts` by nothing: the build would inline `counts`.

- rollup -> dcr_rollup__g2
  reference: daily

cites: counts

## Build refused (orchestrated, pkg=dcr, known-red=build refused)

Without strict: the same instruction is refused the same way.

- rollup -> dcr_rollup__g2
  reference: daily

cites: counts

## Note (since=2026-12-12)

> known-red since 93af227d7a (#2395, `#@ persist` on a source is a synonym of
> `#(materialize)`), tracked by issue #2637. A stored source whose `extend`
> joins another stored source recomputes that joined source from the warehouse
> instead of reading its table, so the build succeeds where strict must refuse
> an upstream never built. The docs promise every build is strict
> (materialization.md "Every build is strict"), so the checks here assert that
> rule unchanged; only the steps marked `(known-red)` may fail. Retire the tag
> and the marks when #2637 is fixed and the scenario reports FIXED.
