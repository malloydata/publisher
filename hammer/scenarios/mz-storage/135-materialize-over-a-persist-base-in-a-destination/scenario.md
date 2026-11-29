---
id: materialize-over-a-persist-base-in-a-destination
tags: build-plan, serve-correctness
package: mps
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# `#(materialize)` over a `#@ persist` base, in the same file and another, in a destination

An extension that declares its own `#(materialize)` over a source the persist
leg owns is the materialize leg's: it gets its own table, built over its base's
table with its own `where:` applied, with an edge to the base. One extension is
declared beside the base, one in a file that imports it. Neither inherits the
base's `name=`.

## Publisher

- PERSIST_STORAGE_MODE: on

## Data orders_pg.mps_orders

| order_id:int | region:text | order_date:date | amount:num |
| ------------ | ----------- | --------------- | ---------- |
| 1            | east        | 2026-01-01      | 100        |
| 2            | west        | 2026-01-01      | 50         |
| 3            | east        | 2026-01-02      | 200        |

## Model top.malloy

```malloy
import "base.malloy"

#(materialize) name="mps_west" storage=lake
source: west is all_orders extend { where: region = 'west' }
```

## Model base.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.mps_orders')

#@ persist name="mps_all" storage=lake
source: all_orders is orders -> { select: * }

#(materialize) name="mps_east" storage=lake
source: east is all_orders extend { where: region = 'east' }
```

## Publish

## Build targets

Expect:

| source     | writes   |
| ---------- | -------- |
| all_orders | mps_all  |
| east       | mps_east |
| west       | mps_west |

## Query east

```malloy
run: east -> { aggregate: total is amount.sum() }
```

Expect:

| total:num |
| --------- |
| 300       |

## Query west

```malloy
run: west -> { aggregate: total is amount.sum() }
```

Expect:

| total:num |
| --------- |
| 50        |

## Mutate orders_pg.mps_orders

| order_id:int | region:text | order_date:date | amount:num |
| ------------ | ----------- | --------------- | ---------- |
| 4            | west        | 2026-01-03      | 900        |

## Query west (again)

Stale: answered from `west`'s own table.

Expect:

| total:num |
| --------- |
| 50        |
