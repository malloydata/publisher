---
id: an-unexported-persist-source-still-plans
tags: build-plan
package: uxp
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# An unexported `#@ persist` source still plans

`export { r }` limits what an importer of the file sees, not what the file
declares. The persist leg compiles its build sources in the declaring file's
own scope, so `q`, which the file does not export, plans beside `r`.

## Publisher

- PERSIST_STORAGE_MODE: on

## Data orders_pg.uxp_orders

| order_id:int | region:text | order_date:date | amount:num |
| ------------ | ----------- | --------------- | ---------- |
| 1            | east        | 2026-01-01      | 100        |
| 2            | west        | 2026-01-01      | 50         |
| 3            | east        | 2026-01-02      | 200        |

## Model uxp.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.uxp_orders')

#@ persist name="uxp_q"
source: q is orders -> { group_by: region }

#@ persist name="uxp_r"
source: r is orders -> { group_by: order_date }

export { r }
```

## Publish

## Build targets

Expect:

| source | writes |
| ------ | ------ |
| q      | uxp_q  |
| r      | uxp_r  |

## Query r

```malloy
run: r -> { select: order_date; order_by: order_date }
```

Expect:

| order_date |
| ---------- |
| 2026-01-01 |
| 2026-01-02 |
