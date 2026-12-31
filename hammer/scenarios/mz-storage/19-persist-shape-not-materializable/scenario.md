---
id: persist-shape-not-materializable
tags: eligibility, backstop
package: pd
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A table-shaped `#(materialize)` source builds, as `#(materialize)` does

Malloy's `getBuildTargets()` does not plan a filtered pass-through source
(`X is <table> extend { where … }`). Before 0.25.0 Publisher failed the load
for a `#(materialize)` on one (`persist-not-materializable`) rather than serve it
live silently. Since 0.25.0 `#(materialize)` on a source is a synonym of
`#(materialize)`, which stores a source as written, so the filtered
pass-through is built and served from its table, and the code is removed.
The "never a silent fallback" invariant holds: the source is built.

## Publisher

## Data orders_pg.pd_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-02      | 25         |

## Model pd.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.pd_orders')

#(materialize) name="pd_high_value"
source: high_value is orders extend {
  where: amount >= 100
}
```

## Build targets

Expect:

| source     | writes        |
| ---------- | ------------- |
| high_value | pd_high_value |

## Publish (sources=high_value)

expect binding: high_value -> orders_pg

## Query high value

```malloy
run: high_value -> { aggregate: n is count(), total is amount.sum() }
```

servedFrom: database

Expect:

| n | total |
| - | ----- |
| 1 | 100   |
