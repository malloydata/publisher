---
id: a-persist-source-declared-in-a-dot-directory-is-not-planned
tags: build-plan
package: ddp
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A `#(materialize)` source declared in a dot-directory file is not planned

A package's model list skips dot-directories, so a file under `.shared/` is in
no model list, and a stored source declared there is not planned. A listed
model that imports it warns `materialize-not-built`, the build plan refuses it
`dot_directory`, and the source and every query over it are answered live.

## Publisher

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

#(materialize) name="ddp_by_region"
source: by_region is orders -> {
  group_by: region
  aggregate: total is amount.sum()
}
```

## Publish

## Build targets

Expect:

| source | writes |
| ------ | ------ |

## Build refusals

Expect:

| source    | tier     | reason        |
| --------- | -------- | ------------- |
| by_region | database | dot_directory |

## Warns

cites: under a dot-directory

## Query top

```malloy
run: top -> { aggregate: grand }
```

Expect:

| grand:num |
| --------- |
| 350       |
