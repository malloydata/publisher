---
id: an-own-name-over-an-inherited-persist-keeps-its-own-table
tags: build-plan
package: onx
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# An extension that writes its own `#(materialize) name=` keeps its own table

An extension that writes its own `#(materialize) name=x` over a stored base is
its own table, under its own name. An extension that writes nothing of its own
has no table: it reads its base's, whatever its name sorts before.

## Publisher

## Data orders_pg.onx_orders

| order_id:int | region:text | order_date:date | amount:num |
| ------------ | ----------- | --------------- | ---------- |
| 1            | east        | 2026-01-01      | 100        |
| 2            | west        | 2026-01-01      | 50         |
| 3            | east        | 2026-01-02      | 200        |

## Model onx.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.onx_orders')

#(materialize)
source: z_daily is orders -> {
  group_by: order_date
  aggregate: total is amount.sum()
}

source: a_daily is z_daily extend {
  dimension: big is total > 100
}

#(materialize) name="onx_named"
source: named is z_daily extend {
  dimension: doubled is total * 2
}
```

## Publish

## Build targets

`a_daily` has no table of its own. `named` has its own, under its own name.

Expect:

| source  | writes    | entity |
| ------- | --------- | ------ |
| named   | onx_named | B      |
| z_daily | z_daily   | A      |

## Query a_daily

```malloy
run: a_daily -> { select: order_date, total, big; order_by: order_date }
```

Expect:

| order_date | total:num | big  |
| ---------- | --------- | ---- |
| 2026-01-01 | 150       | true |
| 2026-01-02 | 200       | true |

## Query named

```malloy
run: named -> { select: order_date, doubled; order_by: order_date }
```

Expect:

| order_date | doubled:num |
| ---------- | ----------- |
| 2026-01-01 | 300         |
| 2026-01-02 | 400         |
