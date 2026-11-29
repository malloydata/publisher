---
id: collision-enforce-refuses-publish
tags: eligibility, safety, config
package: coe
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A colliding publish is refused

A within-package persist-target collision is a hard **publish rejection** on the
author-in-the-loop publish path (POST /packages): two sources would overwrite
each other's table, and one source's readers would get the other's rows. There
is no opt-out.

`alpha` and `beta` both declare `name="coe_dup" storage=lake` — the collision.

Package versioning is off: `## Republish` re-publishes in place (`POST /packages` with no location), which a versioned package refuses with `PACKAGE_IS_VERSIONED`. This scenario is about the collision gate, not versions.

## Publisher

- PUBLISHER_PACKAGE_VERSIONING: off

## Data orders_pg.coe_orders

| order_id:int | order_date:date | region:text | amount:num |
| ------------ | --------------- | ----------- | ---------- |
| 1            | 2026-01-01      | US          | 100        |
| 2            | 2026-01-02      | EU          | 200        |

## Model coe.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.coe_orders')

#@ persist name="coe_dup" storage=lake
source: alpha is orders -> {
  group_by: order_date
  aggregate: n is count()
}

#@ persist name="coe_dup" storage=lake
source: beta is orders -> {
  group_by: region
  aggregate: total is amount.sum()
}
```

## Republish refused coe

Publishing the colliding package is rejected.

cites: resolve to the same materialized table
