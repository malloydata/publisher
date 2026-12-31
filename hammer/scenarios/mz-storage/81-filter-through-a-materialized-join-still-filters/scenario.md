---
id: filter-through-a-materialized-join-still-filters
tags: serve-correctness, joins
package: fmj
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A filter reaching through a materialized join still serves only the rows it selects

`north_orders` filters through a join to `regions`, and `regions` IS materialized
into the same warehouse, so in the served copy both are re-rooted there, the join is
kept as written, and the filter resolves over the stored tables. `broken_orders`
next to it filters through a join to `tiers`, which is NOT materialized and is
read live from `orders_pg`. Its `where:` compares `tiers.tier_name`, a string, and a
stored table does not keep its source's collation, so the served copy cannot show
the filter selects the rows it selects live (`served_copy_row_scope_comparison`),
and `broken_orders` answers live.

This scenario deliberately does NOT assert which tier answers `north_orders`: the
rule is that the rows are the rows the filter selects, whichever path answers
them.

What it does pin is that no arrangement here serves `north_orders` unfiltered —
375 rather than 150 is the failure this guards against — and that `big_orders`,
whose filter needs nothing but the stored columns, keeps its tier regardless.

There is deliberately no post-mutation assertion on `north_orders`: a stale
answer and a fresh one are both correct, and asserting either would pin the
current tier and turn a fix into a red scenario.

## Publisher

## Data orders_pg.fmj_regions

| region_id:text | region_name:text |
| -------------- | ---------------- |
| r1             | North            |
| r2             | South            |

## Data orders_pg.fmj_tiers

| region_id:text | tier_name:text |
| -------------- | -------------- |
| r1             | Gold           |
| r2             | Silver         |

## Data orders_pg.fmj_orders

| order_id:int | amount:num | region_id:text |
| ------------ | ---------- | -------------- |
| 1            | 100        | r1             |
| 2            | 50         | r1             |
| 3            | 200        | r2             |
| 4            | 25         | r2             |

## Model fmj.malloy

`regions` is materialized, so a join to it reads its stored table in the served
copy. `tiers` is not, so a filter through it is answered with `tiers` read live.

```malloy
##! experimental.persistence

#(materialize) name="fmj_regions_t"
source: regions is orders_pg.sql('SELECT region_id, region_name FROM public.fmj_regions')

source: tiers is orders_pg.table('public.fmj_tiers')

#(materialize) name="fmj_north"
source: north_orders is orders_pg.sql('SELECT order_id, amount, region_id FROM public.fmj_orders') extend {
  join_one: regions on region_id = regions.region_id
  where: regions.region_name = 'North'
}

#(materialize) name="fmj_broken"
source: broken_orders is orders_pg.sql('SELECT order_id, amount, region_id FROM public.fmj_orders') extend {
  join_one: tiers on region_id = tiers.region_id
  where: tiers.tier_name = 'Gold'
}

#(materialize) name="fmj_big"
source: big_orders is orders_pg.sql('SELECT order_id, amount, region_id FROM public.fmj_orders') extend {
  where: amount >= 100
}
```

## Publish

expect binding: big_orders -> orders_pg

## Query north total

Orders 1 and 2 are in North. 375 here would mean the filter was dropped.

```malloy
run: north_orders -> { aggregate: total is amount.sum() }
```

Expect:

| total:num |
| --------- |
| 150       |

## Query broken total

The genuinely unservable one, and still correct — served live.

```malloy
run: broken_orders -> { aggregate: total is amount.sum() }
```

Expect:

| total:num |
| --------- |
| 150       |

## Query big total

```malloy
run: big_orders -> { aggregate: total is amount.sum() }
```

Expect:

| total:num |
| --------- |
| 300       |

## Mutate orders_pg.fmj_orders

| order_id:int | amount:num | region_id:text |
| ------------ | ---------- | -------------- |
| 99           | 1000       | r1             |

## Query big total (again)

Stale `300` ⇒ `big_orders` kept the tier while two siblings lost it.

```malloy
run: big_orders -> { aggregate: total is amount.sum() }
```

Expect:

| total:num |
| --------- |
| 300       |
