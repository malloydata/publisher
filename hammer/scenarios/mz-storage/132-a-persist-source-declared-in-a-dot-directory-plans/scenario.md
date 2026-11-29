---
id: a-persist-source-declared-in-a-dot-directory-plans
tags: build-plan
package: ddp
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A `#@ persist` source declared in a dot-directory file plans

A package's model list skips dot-directories, so a file under `.shared/` is in
no model list. A persisted source declared there, which a listed model imports,
is still planned, from its own file's compile.

## Publisher

- PERSIST_STORAGE_MODE: on

## Data orders_pg.ddp_orders

| order_id:int | region:text | order_date:date | amount:num |
| ------------ | ----------- | --------------- | ---------- |
| 1            | east        | 2026-01-01      | 100        |
| 2            | west        | 2026-01-01      | 50         |
| 3            | east        | 2026-01-02      | 200        |

## Model ddp.malloy

```malloy
import ".shared/base.malloy"

source: top is by_region extend { measure: grand is total.sum() }
```

## Model ddp/.shared/base.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.ddp_orders')

#@ persist name="ddp_by_region"
source: by_region is orders -> {
  group_by: region
  aggregate: total is amount.sum()
}
```

## Publish

## Build targets

Expect:

| source    | writes        |
| --------- | ------------- |
| by_region | ddp_by_region |

## Query top

```malloy
run: top -> { aggregate: grand }
```

Expect:

| grand:num |
| --------- |
| 350       |
