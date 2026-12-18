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

`alpha` and `beta` both declare `name="coe_dup"` — the collision.


## Publisher


## Data orders_pg.coe_orders

| order_id:int | order_date:date | region:text | amount:num |
| ------------ | --------------- | ----------- | ---------- |
| 1            | 2026-01-01      | US          | 100        |
| 2            | 2026-01-02      | EU          | 200        |

## Model coe.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.coe_orders')

#(materialize) name="coe_dup"
source: alpha is orders -> {
  group_by: order_date
  aggregate: n is count()
}

#(materialize) name="coe_dup"
source: beta is orders -> {
  group_by: region
  aggregate: total is amount.sum()
}
```

## Republish refused coe

Publishing the colliding package is rejected, with the `#(materialize)`
collision a `#(materialize)` source is read as since 0.25.0.

cites: also writes, so each build would overwrite the other
