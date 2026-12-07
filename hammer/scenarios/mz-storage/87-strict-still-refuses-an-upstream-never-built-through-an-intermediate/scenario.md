---
id: strict-still-refuses-an-upstream-never-built-through-an-intermediate
tags: orchestration, chained, build-control
package: snb
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# strictUpstreams: an upstream never built is still refused when it is reached through an intermediate

`strict-upstreams-refused` pins the direct case: `rollup` names `daily`, `daily`
was never built nor referenced, and the build is refused. This is the same rule
with a non-persisted source between them. Carrying intermediates into the build
widened what a build can express; it must not have widened what it permits. A
persisted upstream the build cannot read is missing whichever path reaches it,
and no build recomputes a persisted upstream from its definition, which would
rebuild a table the orchestrator meant to pin.

So: same model as `chained-through-an-intermediate`, `rollup` built alone under
strict with `daily` neither built nor referenced, and the run refuses, naming
the missing upstream.

## Publisher

## Data orders_pg.snb_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-02      | 200        |

## Model snb.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.snb_orders')

#(materialize) name="snb_daily"
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}

source: daily_wide is daily -> { select: * } extend {
  dimension: big_day is total_amount > 100
}

#(materialize) name="snb_rollup"
source: rollup is daily_wide -> {
  aggregate: grand_total is total_amount.sum()
}
```

## Build refused (orchestrated, pkg=snb)

`daily` is a persisted upstream of `rollup`, reached through `daily_wide`, and
nothing in this build provides it. The build refuses rather than recomputing
it, and the refusal names the upstream and its file and says it has no table
this build can read (not built yet, or supplied where this build cannot read
it). The cite is the refusal's own wording, not the compiler's manifest miss, so
this pins that the refusal is decided from what the source reaches.

- rollup -> snb_rollup__g1

cites: its persisted upstream 'daily' (snb.malloy) has no table this build can read
