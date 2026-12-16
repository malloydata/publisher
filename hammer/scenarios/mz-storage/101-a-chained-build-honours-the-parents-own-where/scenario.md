---
id: a-chained-build-honours-the-parents-own-where
tags: orchestration, chained, serve-correctness, known-red
package: pow
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A chained build honours the parent's own `where:`

A persist source's build SQL is the persisted relation alone: an extend-block
`where:` on the source is not in its table and refines the relation when it
is read — which is why the served copy keeps it: a re-root replaces only the
declaration's base and keeps its `extend` blocks as written. `daily` is declared with
`extend { where: total_amount > 100 }`, so its stored table holds every day,
and reading `daily` means reading the filtered rows.

A chained build rebinds `daily`'s table as the parent, and must re-declare
that `where:` on the binding — otherwise `rollup` (directly over `daily`) and
`rollup_wide` (over it through an intermediate) sum unfiltered rows, and the
stored answer is wrong in a way nothing reports. The right answer is 350:
2026-01-01 (150) and 2026-01-02 (200); 2026-01-03 (50) is excluded.

## Publisher

## Data orders_pg.pow_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-01      | 50         |
| 3            | 2026-01-02      | 200        |
| 4            | 2026-01-03      | 50         |

## Model pow.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.pow_orders')

#@ persist name="pow_daily"
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
} extend {
  where: total_amount > 100
}

source: daily_wide is daily -> { select: * }

#@ persist name="pow_rollup"
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}

#@ persist name="pow_rollup_wide"
source: rollup_wide is daily_wide -> {
  aggregate: grand_total is total_amount.sum()
}
```

## Publish

expect binding: daily -> orders_pg
expect binding: rollup -> orders_pg
expect binding: rollup_wide -> orders_pg
expect upstreams: rollup -> reused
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

## Query rollup

```malloy
run: rollup -> { select: grand_total }
```

Expect:

| grand_total:num |
| --------------- |
| 350             |

## Query rollup_wide

```malloy
run: rollup_wide -> { select: grand_total }
```

Expect:

| grand_total:num |
| --------------- |
| 350             |

## Mutate orders_pg.pow_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 99           | 2026-01-03      | 1000       |

## Build (orchestrated, pkg=pow)

Both rollups alone, over the stored `daily`.

- rollup -> pow_rollup__g2 (reused)
- rollup_wide -> pow_rollup_wide__g2 (reused)
  reference: daily

## Bind pow

## Query rollup (again)

Still 350: the stored `daily` rows, filtered.

Expect:

| grand_total:num |
| --------------- |
| 350             |

## Query rollup_wide (again)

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
> rule unchanged. Retire this tag when #2635 is fixed and the scenario reports
> FIXED.
