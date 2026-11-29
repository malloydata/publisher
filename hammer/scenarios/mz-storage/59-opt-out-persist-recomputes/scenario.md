---
id: opt-out-persist-recomputes
tags: serve-correctness, freshness, eligibility
package: nop
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# `#@ -persist` opts a source out of reading the pre-built table

The persistence experiment documents an opt-out annotation:

> `#@ -persist` — Opt out: recomputes the query instead of using the pre-built
> table

Nothing in the publisher tests it, on either tier, and nothing in the storage
serve path could honor it: serve bindings are keyed by source NAME and re-declare
the persisted base as a virtual source, so every reader of that base picks up the
stored table whether or not it asked to opt out. Whether that is wrong depends on
what the annotation is supposed to do, and the two available accounts disagree —
the documentation says the query is recomputed, while malloy's own
`findPersistentDependencies` flattens a non-persistent source so its persistent
dependencies "bubble up," which reads as the parent's table still being
substituted underneath.

The documentation's account is the one that holds, and the annotation is doing real
work rather than being a no-op: a PLAIN extension of the same source reads the stored
snapshot instead. That contrast is pinned by `extended-source-inherits-persist`, where a
plain extension is served from its base's table (`servedFrom: storage`), and by
`extend-routes-to-the-base-table`, which proves the same read by mutating the warehouse.

`daily` is persisted into the lake; `daily_optout` extends it under `#@ -persist`.
After the build, the live source is mutated, so a STALE answer means the reader was
served from the stored snapshot and a FRESH one means it was recomputed.

Two things are asserted separately, because the annotation could plausibly affect
one and not the other: that `daily_optout` is not a build target, and that querying
it returns fresh rather than stored rows.

Assertion 1 does not distinguish the opt-out from a plain extension on its own: since the
persist flip (rule E1, `docs/persist-v2-native-design.md` §3.3) a plain extension with no
annotation of its own is not a build target either. What the opt-out alone changes is
assertion 2, the serve path.

## Publisher

## Data orders_pg.nop_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-01      | 50         |
| 3            | 2026-01-02      | 200        |

## Model nop.malloy

`daily_optout` reads `daily` and adds a computed field — the shape the
documentation's own example uses — but opts out of the pre-built table.

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.nop_orders')

#@ persist name="nop_daily" storage=lake
source: daily is orders -> {
  group_by: order_date
  aggregate: total is amount.sum()
}

#@ -persist
source: daily_optout is daily extend {
  dimension: doubled is total * 2
}
```

## Publish nop

expect binding: daily -> lake

## Build targets

`daily_optout` must not appear at all — the opt-out keeps it from being a target,
so only the base writes `nop_daily`.

Expect:

| source | writes    |
| ------ | --------- |
| daily  | nop_daily |

## Query base

```malloy
run: daily -> { select: order_date, total; order_by: order_date asc }
```

Expect:

| order_date | total |
| ---------- | ----- |
| 2026-01-01 | 150   |
| 2026-01-02 | 200   |

## Mutate orders_pg.nop_orders

Diverge the live source from the stored snapshot, so stale-vs-fresh distinguishes
the two serving paths.

```sql
INSERT INTO nop_orders VALUES (4, '2026-01-01', 1000);
```

## Query base (again)

The base still serves the stored snapshot — confirms storage routing is active
for this package at the moment the opt-out is probed.

Expect:

| order_date | total |
| ---------- | ----- |
| 2026-01-01 | 150   |
| 2026-01-02 | 200   |

## Query the opted-out reader

FRESH (1150, not the stored 150) ⇒ recomputed rather than read from the stored
table. Contrast `## Query base (again)` directly above, which is stale from the same
package in the same run.

```malloy
run: daily_optout -> { select: order_date, total, doubled; order_by: order_date asc }
```

Expect:

| order_date | total | doubled |
| ---------- | ----- | ------- |
| 2026-01-01 | 1150  | 2300    |
| 2026-01-02 | 200   | 400     |
