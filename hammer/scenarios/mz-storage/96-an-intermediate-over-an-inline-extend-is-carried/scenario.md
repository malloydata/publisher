---
id: an-intermediate-over-an-inline-extend-is-carried
tags: orchestration, chained, build-control, serve-correctness, known-red
package: iie
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# An intermediate over a named extension is carried

`hits is daily_j -> { … }`, where `daily_j is daily extend { join_one: r is
regions_kept … }`, is "join, then aggregate" over two stored sources. Both
`daily` and `regions_kept` are stored, so `hits` reads only stored tables and
`rollup`, stored over `hits`, is a chained build. The build must carry `hits`
and the extension it reads — the base it extends, and the join it declares —
or `rollup`'s model does not compile, and strict refuses a source whose every
input is a stored table.

The extension is named rather than written inline in `hits`'s statement
(`(daily extend { … }) -> { … }`) because since 0.25.0 (#2395) a query that
refines a `#@ persist` source inline is recomputed from the warehouse by design
(docs/upgrading-to-0.25.md); only a named source reads `daily`'s table.

## Publisher

## Data orders_pg.iie_orders

| order_id:int | region_id:int | amount:num |
| ------------ | ------------- | ---------- |
| 1            | 10            | 100        |
| 2            | 20            | 50         |
| 3            | 10            | 200        |

## Data orders_pg.iie_regions

| region_id:int | region:text |
| ------------- | ----------- |
| 10            | east        |
| 20            | west        |

## Model iie.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.iie_orders')
source: regions is orders_pg.table('public.iie_regions')

#@ persist name="iie_daily"
source: daily is orders -> {
  group_by: region_id
  aggregate: total is amount.sum()
}

#@ persist name="iie_regions_t"
source: regions_kept is regions -> { select: * }

source: daily_j is daily extend {
  join_one: r is regions_kept on region_id = r.region_id
}

source: hits is daily_j -> {
  group_by: region is r.region
  aggregate: total is total.sum()
}

#@ persist name="iie_rollup"
source: rollup is hits -> {
  group_by: region
  aggregate: grand_total is total.sum()
}
```

## Publish (known-red=upstreams)

expect binding: daily -> orders_pg
expect binding: regions_kept -> orders_pg
expect binding: rollup -> orders_pg
expect upstreams: rollup -> reused

## Query rollup

```malloy
run: rollup -> { select: region, grand_total; order_by: region asc }
```

Expect:

| region | grand_total:num |
| ------ | --------------- |
| east   | 300             |
| west   | 50              |

## Mutate orders_pg.iie_orders

| order_id:int | region_id:int | amount:num |
| ------------ | ------------- | ---------- |
| 99           | 10            | 1000       |

## Build (orchestrated, pkg=iie, known-red=upstreams)

Strict: `rollup` alone over the two stored tables, through the inline extend.

- rollup -> iie_rollup__g2 (reused)
  reference: daily
  reference: regions_kept

## Bind iie

## Query rollup (again, known-red)

East still 300: read from `daily`'s table.

Expect:

| region | grand_total:num |
| ------ | --------------- |
| east   | 300             |
| west   | 50              |

## Note (since=2026-12-12)

> known-red, tracked by issue #2635: a build that reads its stored parent
> through a named, non-stored intermediate (here `hits` over `daily_j`)
> recomputes the parent from the warehouse instead of reading its table. The
> checks assert the documented rule unchanged; only the steps marked
> `(known-red)` may fail. Retire the tag and the marks when #2635's fix lands and
> the scenario reports FIXED.
