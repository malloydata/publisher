---
id: freshness-window
tags: serve-correctness, freshness
package: fr
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Freshness gate on a stored table — the declaration alone decides

A bound table is held to its source's declared `{window, fallback}`; the host's
manifest gives only the table's `dataAsOf`. Within its bound (twice the window)
the query's pin reads the table; past it, `fallback="live"` leaves it out of the
build manifest, so the query is answered live. A window or fallback the host
still stamps on the entry is ignored, so it neither expires a table the
declaration still serves nor keeps one the declaration has expired.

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

#(materialize) name="fr_daily" freshness.window="1h" freshness.fallback="live"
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

## Bind fr (fresh=1, fallback=stale_ok)

Bind the entry with the `dataAsOf` its build recorded: minutes old, inside the
declared 1h window. The host also stamps a 1s window and `stale_ok`, as a host
did before 0.25.0; neither is read.

## Query base (again)

Still `150` ⇒ the table is served, within the declared window, whatever the
host's 1s window says.

Expect:

| order_date | total_amount |
| ---------- | ------------ |
| 2026-01-01 | 150          |
| 2026-01-02 | 200          |

## Bind fr (asof=2000-01-01T00:00:00Z, fresh=999999999, fallback=stale_ok)

The same entry with its data as of the year 2000: past the declared bound (2h).
The host's wide window and `stale_ok` (read as `refuse` while hosts owned it)
do not keep it.

## Query base (again)

Live ⇒ `1150`. The declared `fallback="live"` answered from the source
warehouse past the declared bound.

Expect:

| order_date | total_amount |
| ---------- | ------------ |
| 2026-01-01 | 1150         |
| 2026-01-02 | 200          |
