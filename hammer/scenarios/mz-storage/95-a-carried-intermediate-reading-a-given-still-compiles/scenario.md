---
id: a-carried-intermediate-reading-a-given-still-compiles
tags: orchestration, chained, build-control, serve-correctness, givens, known-red
package: cig
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A carried intermediate reading a given still compiles

`daily_wide` sits between the stored `daily` and the stored `rollup`, and one
of its dimensions reads a model `given:` — a per-request value the model
declares and the build never binds. `rollup` reads none of that dimension. The
chained build carries `daily_wide`'s text into the model it compiles over the
rebound parent, and that text names `$REGION`; a model that does not declare
`REGION` does not compile, and the build would report a shape it could not
carry — refused outright under `strictUpstreams` — for a source whose only
sin is standing next to a given.

So the chained build declares the author model's givens, as the served copy
does by being the author's own model text, and `rollup` is built from `daily`'s
table: `reused`, and stale after the warehouse changes.

## Publisher

## Data orders_pg.cig_orders

| order_id:int | order_date:date | region:text | amount:num |
| ------------ | --------------- | ----------- | ---------- |
| 1            | 2026-01-01      | east        | 100        |
| 2            | 2026-01-01      | west        | 50         |
| 3            | 2026-01-02      | east        | 200        |

## Model cig.malloy

```malloy
##! experimental { persistence givens }

given: REGION :: string

source: orders is orders_pg.table('public.cig_orders')

#@ persist name="cig_daily"
source: daily is orders -> {
  group_by: order_date, region
  aggregate: total is amount.sum()
}

source: daily_wide is daily -> { select: * } extend {
  dimension: is_focus is pick 'yes' when region = $REGION else 'no'
}

#@ persist name="cig_rollup"
source: rollup is daily_wide -> {
  aggregate: grand_total is total.sum()
}
```

## Publish (known-red=upstreams)

expect binding: daily -> orders_pg
expect binding: rollup -> orders_pg
expect upstreams: rollup -> reused

## Query rollup

```malloy
run: rollup -> { select: grand_total }
```

Expect:

| grand_total:num |
| --------------- |
| 350             |

## Mutate orders_pg.cig_orders

| order_id:int | order_date:date | region:text | amount:num |
| ------------ | --------------- | ----------- | ---------- |
| 99           | 2026-01-03      | east        | 1000       |

## Build (orchestrated, pkg=cig, known-red=upstreams)

Strict: `rollup` alone over the stored `daily`, through the intermediate that
reads the given. Succeeds, from the table.

- rollup -> cig_rollup__g2 (reused)
  reference: daily

## Bind cig

## Query rollup (again, known-red)

Still 350: the rows came from `daily`'s stored table.

Expect:

| grand_total:num |
| --------------- |
| 350             |

## Note (since=2026-12-12)

> known-red since 93af227d7a (#2395, `#@ persist` on a source is a synonym of
> `#(materialize)`), tracked by issue #2635. A `#@ persist` downstream that reads
> its stored parent through a named, non-stored, query-shaped intermediate
> (such as `mid is up -> { select: * }`) is recomputed from the warehouse instead of built
> over the parent's table, and strict does not refuse it. The docs promise the
> parent's table is read (materialization-migration.md "What builds the same";
> materialization.md "Every build is strict"), so the checks here assert that
> rule unchanged; only the steps marked `(known-red)` may fail. Retire the tag
> and the marks when #2635 is fixed and the scenario reports
> FIXED.
