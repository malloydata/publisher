---
id: chained-through-an-intermediate
tags: serve-correctness, chained, orchestration, known-red
package: cti
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A stored source reads its stored upstream through the sources between them

`chained-persist` proves a downstream that NAMES its stored upstream is built by
reading the upstream's table. Models rarely name it directly: the public
sources are `select: *` wrappers, an `extend` adds a dimension, a query reshapes
the rows, and the `#@ persist` sits one or more sources above the one that is
stored. Here `rollup` reads `daily` only through `daily_wide`, a non-persisted
`extend` over it.

The rule is the same one: the build must read `daily`'s stored table, carrying
`daily_wide` into the model it compiles rather than treating it as an undefined
name. Both paths produce the same 375, so the number is not the proof. The
proof is the strict orchestrated rebuild after the warehouse changes: `reused`
on the entry, and a rollup that still reads 375 because it was computed from
`daily`'s snapshot, not from the warehouse.

## Publisher

## Data orders_pg.cti_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-01      | 50         |
| 3            | 2026-01-02      | 200        |
| 4            | 2026-01-02      | 25         |

## Model cti.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.cti_orders')

#@ persist name="cti_daily"
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}

source: daily_wide is daily -> { select: * } extend {
  dimension: big_day is total_amount > 100
}

#@ persist name="cti_rollup"
source: rollup is daily_wide -> {
  aggregate: grand_total is total_amount.sum()
}
```

## Publish (known-red=upstreams)

Both materialize, and `rollup` is built from `daily`'s stored table — through
`daily_wide`, which the build carries.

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

## Mutate orders_pg.cti_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 99           | 2026-01-03      | 1000       |

## Build (orchestrated, pkg=cti, known-red=upstreams)

Rebuild `rollup` alone, reusing the `daily` already built, under strict. The
entry must say the upstream was reused: a recompute would have read the
warehouse, where a 1000 now sits.

- rollup -> cti_rollup__g2 (reused)
  reference: daily

## Bind cti

## Query rollup (again, known-red)

Still 375: computed from `daily`'s stored rows, which predate the mutation.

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
