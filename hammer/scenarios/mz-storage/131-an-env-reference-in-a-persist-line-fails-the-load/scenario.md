---
id: an-env-reference-in-a-persist-line-fails-the-load
tags: safety
package: per
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# An `@env.` reference in a `#@ persist` line fails the load

A `#@` route with an `@env.` reference is dropped whole when its values are
read, so a table it names would land where its author did not say. The line
still declares `persist`, so the source is the persist leg's, and the line is
invalid: `persist-invalid`, which fails the load.

## Publisher

- PERSIST_STORAGE_MODE: on

## Data orders_pg.per_orders

| order_id:int | region:text | order_date:date | amount:num |
| ------------ | ----------- | --------------- | ---------- |
| 1            | east        | 2026-01-01      | 100        |
| 2            | west        | 2026-01-01      | 50         |
| 3            | east        | 2026-01-02      | 200        |

## Model per.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.per_orders')

#@ persist name=@env.PER_TABLE_NAME
source: by_region is orders -> { group_by: region }
```

## Rejected per

## Build refused per

cites: [persist-invalid]
