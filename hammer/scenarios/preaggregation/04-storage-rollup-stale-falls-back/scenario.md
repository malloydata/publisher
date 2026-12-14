---
id: preaggregate-storage-stale-falls-back
tags: serve-correctness, preaggregation, storage, freshness
package: pf
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A stale rollup leaves the serving set, and the query is answered from the base

Freshness is orthogonal to placement: a rollup bound past the bound its declared
window gives, with a declared `fallback="live"`, is left out of the query's pinned
tables exactly as an authored persisted source is, and the query is answered from
the base instead.

Worth its own scenario because a rollup's fallback takes a different path from an
ordinary source's. When a stored source is left out, the served copy keeps that source
as written and the query reads its own definition. When a rollup is left out, the
rollup leg has no table to read and declines (`rollup_stale`), and the query is
answered from the base. Two different mechanisms reaching the same place, and only one
of them is exercised by `freshness-window`.

The declaration alone decides: the host stamps the same 1s window and `stale_ok` on
both binds, as a host did before 0.25.0, and neither is read. The two outcomes are
distinguished by the table's `dataAsOf` against the declared window alone.

## Publisher

## Data orders_pg.pf_orders

| order_id:int | category:text | amount:num |
| ------------ | ------------- | ---------- |
| 1            | books         | 100        |
| 2            | books         | 50         |
| 3            | tools         | 200        |

## Model pf.malloy

```malloy
##! experimental { persistence composite_sources }

source: orders is orders_pg.table('public.pf_orders') extend {
  measure:
    #(rollup) grain=["category"] freshness.window="1h" freshness.fallback="live"
    total is amount.sum()
}
```

## Publish

## Query by category

```malloy
run: orders -> { group_by: category; aggregate: total; order_by: category asc }
```

Expect:

| category | total |
| -------- | ----- |
| books    | 150   |
| tools    | 200   |

## Mutate orders_pg.pf_orders

So a recompute (`1150`) differs from what the rollup stored.

| order_id:int | category:text | amount:num |
| ------------ | ------------- | ---------- |
| 99           | books         | 1000       |

## Bind pf (fresh=1, fallback=stale_ok)

The entry keeps the `dataAsOf` its build recorded: minutes old, inside the declared
1h window. The host's 1s window and `stale_ok` are ignored.

## Query by category (again)

Still `150` — within the declared window the rollup's table is in the query's pin and
the stored answer is returned.

Expect:

| category | total |
| -------- | ----- |
| books    | 150   |
| tools    | 200   |

## Bind pf (asof=2000-01-01T00:00:00Z, fresh=999999999, fallback=stale_ok)

The same entry with its data as of the year 2000: past the declared bound (2h),
whatever the host's wide window says.

## Query by category (again)

`1150`. The member left the serving set, the composite was left covering nothing, and
the query was answered from the base — correct, unaccelerated, and silent, which is why
the fallback is logged at info rather than debug.

The answer is a single `GROUP BY` of the base, not a rollup recomputed and then merged.
That distinction is invisible in the rows and is the reason the database companion is
skipped when every rollup is stored: its composite would still pick the rollup
member, find no database table behind it, and rebuild the rollup at query time — two
stages to produce what one stage already produces.

Expect:

| category | total |
| -------- | ----- |
| books    | 1150  |
| tools    | 200   |
