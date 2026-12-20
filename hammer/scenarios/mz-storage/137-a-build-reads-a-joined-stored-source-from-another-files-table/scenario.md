---
id: a-build-reads-a-joined-stored-source-from-another-files-table
tags: orchestration, chained, build-control
package: xjs
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A build reads a joined stored source from another file's table

`counts.malloy` declares the persisted `counts`; `daily.malloy` imports it and
declares the persisted `daily`, whose own `extend {}` joins `counts`;
`rollup.malloy` imports `daily.malloy` and persists `rollup` over `daily`,
reading `c.order_count` through that join. This is
`a-dependency-only-the-compiler-reaches-is-still-strict` with each source in
its own file.

`daily`'s build source carries the join to every build that reads `daily`'s
table, so `rollup`'s build reads `counts`'s table as well as `daily`'s, though
`counts` is declared in another file. With `daily` supplied by reference and
`counts` by nothing, that build would have to recompute `counts`, which no
build does: it is refused, citing `counts`. With both supplied, it builds.

## Publisher

## Data orders_pg.xjs_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-01      | 50         |
| 3            | 2026-01-02      | 200        |

## Model xjs/rollup.malloy

The entry model, declared first so queries run against it.

```malloy
##! experimental.persistence
import "daily.malloy"

#(materialize) name="xjs_rollup"
source: rollup is daily -> {
  aggregate:
    grand_total is total_amount.sum()
    orders is c.order_count.sum()
}
```

## Model xjs/daily.malloy

```malloy
##! experimental.persistence
import "counts.malloy"

#(materialize) name="xjs_daily"
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
} extend {
  join_one: c is counts on order_date = c.order_date
}
```

## Model xjs/counts.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.xjs_orders')

#(materialize) name="xjs_counts"
source: counts is orders -> {
  group_by: order_date
  aggregate: order_count is count()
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

## Build refused (orchestrated, pkg=xjs)

`daily` by reference, `counts` by nothing: the build would recompute `counts`.

- rollup -> xjs_rollup__g2
  reference: daily

cites: counts

## Build (orchestrated, pkg=xjs)

Both by reference: the build reads both tables.

- rollup -> xjs_rollup__g3 (reused)
  reference: daily
  reference: counts
