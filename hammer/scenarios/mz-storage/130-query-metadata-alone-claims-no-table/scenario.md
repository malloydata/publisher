---
id: query-metadata-alone-claims-no-table
tags: build-plan
package: qmo
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# `#@ queryMetadata` alone claims no table

Any source may carry `#@ queryMetadata`; it moves no address and claims no
table. A table-shaped source with it loads unchanged, never
`persist-not-materializable`. A query-shaped source with only it gets no table.
A `#(materialize)` source with it stays the materialize leg's. An extension of a
persisted source with only it reads its base's table.

## Publisher

- PERSIST_STORAGE_MODE: on

## Data orders_pg.qmo_orders

| order_id:int | region:text | order_date:date | amount:num |
| ------------ | ----------- | --------------- | ---------- |
| 1            | east        | 2026-01-01      | 100        |
| 2            | west        | 2026-01-01      | 50         |
| 3            | east        | 2026-01-02      | 200        |

## Model qmo.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.qmo_orders')

#@ queryMetadata.team="ops"
source: tagged_table is orders extend { dimension: one is 1 }

#@ queryMetadata.team="ops"
source: tagged_query is orders -> { group_by: region }

#(materialize) name="qmo_mq"
#@ queryMetadata.team="ops"
source: mq is orders extend { measure: n is count() }

#@ persist name="qmo_base"
source: qm_base is orders -> { select: * }

#@ queryMetadata.team="ops"
source: qm_ext is qm_base extend { dimension: two is 2 }
```

## Publish

## Build targets

Expect:

| source  | writes   |
| ------- | -------- |
| mq      | qmo_mq   |
| qm_base | qmo_base |

## Query mq

```malloy
run: mq -> { group_by: region; aggregate: n; order_by: region }
```

Expect:

| region | n:num |
| ------ | ----- |
| east   | 2     |
| west   | 1     |

## Query qm_ext

```malloy
run: qm_ext -> { group_by: region, two; aggregate: total is amount.sum(); order_by: region }
```

Expect:

| region | two:num | total:num |
| ------ | ------- | --------- |
| east   | 2       | 300       |
| west   | 2       | 50        |
