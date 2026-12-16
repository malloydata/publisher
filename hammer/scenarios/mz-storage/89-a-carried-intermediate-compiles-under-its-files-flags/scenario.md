---
id: a-carried-intermediate-compiles-under-its-files-flags
tags: serve-correctness, chained, known-red
package: cfl
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# An intermediate carried into a chained build compiles under the `##!` flags of the file that declares it

A declaration is written under its file's flags. `daily_public` uses
`include {}`, which `access_modifiers` enables, and the author's file enables
it. The model a chained build compiles is one the build assembles, so the flags
it carries are a choice — and one that carried only its own two would refuse
exactly the declarations the author's file accepts, failing the build with
`Experimental flag 'access_modifiers' is not set` on a source that compiles
fine in place.

So the rule: a chained build compiles the sources it carries under the flags of
the files they come from. `rollup` reads `daily` through `daily_public`, and it
is built from `daily`'s stored table.

## Publisher

## Data orders_pg.cfl_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-01      | 50         |
| 3            | 2026-01-02      | 200        |
| 4            | 2026-01-02      | 25         |

## Model cfl.malloy

```malloy
##! experimental { persistence, access_modifiers }

source: orders is orders_pg.table('public.cfl_orders')

#@ persist name="cfl_daily"
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
  aggregate: order_count is count()
}

source: daily_public is daily -> { select: * } include {
  public:
    order_date
    total_amount
}

#@ persist name="cfl_rollup"
source: rollup is daily_public -> {
  aggregate: grand_total is total_amount.sum()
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
| 375             |

## Mutate orders_pg.cfl_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 99           | 2026-01-03      | 1000       |

## Build (orchestrated, pkg=cfl, known-red=upstreams)

- rollup -> cfl_rollup__g2 (reused)
  reference: daily

## Bind cfl

## Query rollup (again, known-red)

Stale ⇒ computed from `daily`'s stored rows, through the carried `include {}`.

Expect:

| grand_total:num |
| --------------- |
| 375             |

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
