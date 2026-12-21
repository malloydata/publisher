---
id: runtime-fallback-reads-the-served-shape
tags: serve-correctness, orchestration, needs-attention
package: rfs
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A source's fallback must be decided by what is serving it

`runtime-fallback-honors-live` establishes the promise for one source: a store that
fails under a routed query degrades to live (a table gone since the bind does so
whatever the binding's fallback says). This scenario is about **whose** declaration decides,
once a package has more than one binding.

Each source declares its own `freshness.fallback`, so a package with mixed
fallbacks is the ordinary case rather than an edge one. (The declaration alone
decides it: a fallback a host stamps on a manifest entry is ignored.) The
declaration that governs a query must therefore be the one attached to what is
actually serving it.

**The rule: a binding that is not serving does not get a vote.** A sibling entry the
bind already declined — one whose table it could not read, which is therefore being
served live for that very reason — must not decide the policy for a source that IS
serving from its table.

Here `weekly` declares `fallback="refuse"`, the fallback under which a failed stored
read returns its error, but its table is gone before the bind, so the bind does not
serve from it. `daily` is fresh and declares `fallback="live"`. Its table is
then replaced out-of-band by a view of the same columns whose read fails with a
division by zero: a run-time failure that is not a schema error, so it degrades to
live only when every binding that serves alongside `daily` allows it (a table that is
gone, or has lost a column, answers live whatever the bindings say, and so could not
show the rule). `daily` says the tier is optional, and nothing serving alongside it
says otherwise, so the query is recomputed live. Were `weekly` serving, its
`refuse` would keep the error.

## Publisher

## Data orders_pg.rfs_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-01      | 50         |

## Model rfs.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.rfs_orders')

#(materialize) name="rfs_daily" freshness.fallback="live"
source: daily is orders -> {
  group_by: order_date
  aggregate: total is amount.sum()
}

#(materialize) name="rfs_weekly" freshness.fallback="refuse"
source: weekly is orders -> {
  group_by: order_date
  aggregate: orders_count is count()
}
```

## Publish

Both sources materialize, so both physical tables really exist and the manifest below
is honest about the tables — only the declared fallbacks differ.

expect binding: daily -> orders_pg
expect binding: weekly -> orders_pg

## Mutate orders_pg.rfs_orders

Append to the SOURCE only, so a later 1050 proves the answer was recomputed live.

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 99           | 2026-01-01      | 900        |

## Query daily

The stale 150 proves this is served from the stored table, not recomputed: the
warehouse now holds 1050 (100 + 50 + 900).

```malloy
run: daily -> { select: order_date, total }
```

Expect:

| order_date | total |
| ---------- | ----- |
| 2026-01-01 | 150   |

## Operator orders_pg

`weekly`'s table goes before the host binds: a generation reclaimed under the
manifest that still names it.

```sql
DROP TABLE IF EXISTS public.rfs_weekly;
```

## Manifest rfs

The host binds both entries. Their fallbacks are the declarations': `daily`
optional, `weekly` returning a failed read's error.

- daily -> rfs_daily
- weekly -> rfs_weekly

## Query daily (again)

Still 150. `weekly` being unservable changes nothing for `daily`, which is fresh and
serving from its own table.

Expect:

| order_date | total |
| ---------- | ----- |
| 2026-01-01 | 150   |

## Operator orders_pg

An operator replaces the table `daily` is bound to with a view of the same columns
whose read fails at run time: the columns match its contract, so this is no schema
error, and only the bindings' fallbacks decide whether it degrades.

```sql
DROP TABLE IF EXISTS public.rfs_daily;
CREATE VIEW public.rfs_daily AS
  SELECT order_date, total / (SELECT count(*) - count(*) FROM public.rfs_orders) AS total
  FROM (VALUES (DATE '2026-01-01', 150::numeric)) AS t(order_date, total);
```

## Query daily (again)

The routed query fails with a division by zero. `daily` declares the tier optional,
and the only other binding in the manifest is not serving from a table at all, so it
has no say. 1050 proves the answer came from the warehouse.

Expect:

| order_date | total |
| ---------- | ----- |
| 2026-01-01 | 1050  |

## Note (since=2026-07-27)

> Open question, deliberately not asserted here: the decision is scoped to the
> bindings re-rooted in the model's SERVED COPY, which is per model, not per query.
> So two sources both serving from their tables, one `live` and one `refuse`, are
> fail-closed together — a query touching only the `live` one still errors. That is
> the safe direction and it matches the stated intent ("one fail-closed source is not
> degraded by a permissive neighbour"), but it is coarser than per-source: narrowing
> further means deciding over the tables a query actually reads, which the served
> leg reports (`tablesRead`) but the decision to degrade does not consult. Worth
> deciding whether per-query narrowing is wanted before packages start mixing
> `refuse` with `live` on sources that serve together.
