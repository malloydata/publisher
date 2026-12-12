---
id: freshness-window
tags: serve-correctness, freshness
package: fr
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Freshness gate on a stored table — enforced per fallback

A bound table honors `{window, fallback}`. When a bound entry is stale past its
window, the query's pin decides per `fallback`: `stale_ok` keeps reading the
table, and `live` leaves it out of the build manifest, so the query is answered
live. This scenario drives both outcomes: `stale_ok` keeps serving the (stale)
stored table; `live` recomputes from the source warehouse.

## Publisher

## Data orders_pg.fr_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-01      | 50         |
| 3            | 2026-01-02      | 200        |

## Model fr.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.fr_orders')

#(materialize) name="fr_daily"
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}
```

## Publish

expect binding: daily -> orders_pg

## Query base

```malloy
run: daily -> { select: order_date, total_amount; order_by: order_date asc }
```

Expect:

| order_date | total_amount |
| ---------- | ------------ |
| 2026-01-01 | 150          |
| 2026-01-02 | 200          |

## Mutate orders_pg.fr_orders

Change the source so a live recompute (`1150`) differs from the stored snapshot.

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 99           | 2026-01-01      | 1000       |

## Bind fr (asof=2000-01-01T00:00:00Z, fresh=1, fallback=stale_ok)

Bind the entry stale-past-window (`dataAsOf` = year 2000, 1s window) with
`stale_ok` — keep serving the stale stored table.

## Query base (again)

Still `150` ⇒ `stale_ok` serves the stale stored table (does not recompute).

Expect:

| order_date | total_amount |
| ---------- | ------------ |
| 2026-01-01 | 150          |
| 2026-01-02 | 200          |

## Bind fr (asof=2000-01-01T00:00:00Z, fresh=1, fallback=live)

Same stale entry, now `fallback=live` — the query's pin leaves the table out.

## Query base (again)

Live ⇒ `1150`. The serve honored the window and recomputed from the source
warehouse.

Expect:

| order_date | total_amount |
| ---------- | ------------ |
| 2026-01-01 | 1150         |
| 2026-01-02 | 200          |
