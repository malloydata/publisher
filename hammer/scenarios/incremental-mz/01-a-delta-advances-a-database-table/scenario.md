---
id: incremental-delta-advances
tags: build-control, incremental
package: iv
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# An incremental refresh advances the table by a bounded delta

`refresh="incremental" watermark="…"` lets a refresh apply a bounded delta in
place instead of rebuilding the whole table. This is the end-to-end proof on
Postgres: seed, add upstream rows, refresh (a DELTA, not a rebuild), then ask for
a full rebuild with `reseed`.

Two things make the delta OBSERVABLE rather than something you have to take on
faith, and both are the point of the scenario:

- **A delta is exempt from skip-if-unchanged.** `sourceEntityId` is a hash of the
  SQL, which does not move when data does — so a plain refresh of an unchanged
  model would ordinarily reuse the table (see `skip-unchanged-and-force-refresh`).
  An incremental source is exempt: its `covered_through` boundary, not its content
  address, decides whether there is work.
- **A delta and a rebuild leave DIFFERENT rows.** A rebuild recomputes the whole
  source, so it reads every batch. A delta reads `[covered_through, frontier]`, both
  ends inclusive: from the batch it last recorded through the source's newest. A
  batch below that range is never read again, so a late row restating it reaches
  the table only through a rebuild. So "batch 1 keeps its old total while batch 2
  was restated" is only possible if a delta ran, and "batch 1 has its new total"
  is only possible if a rebuild did.

The watermark is `batch`, a number, on purpose: a number has no clock, so the
mark a run records is the source's newest batch. A `date` or `timestamp` mark is
capped on the run's own clock and each refresh re-reads at least half a day, which
is correct, but the scenario could not choose where each range starts.

## Publisher

## Data orders_pg.iv_orders

Batches 1 and 2, as an upstream that loads in batches would deliver them.

| order_id:int | batch:int | amount:num |
| ------------ | --------- | ---------- |
| 1            | 1         | 100        |
| 2            | 1         | 50         |
| 3            | 2         | 200        |
| 4            | 2         | 25         |

## Model iv.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.iv_orders')

#(materialize) name="iv_batches" refresh="incremental" watermark="batch"
source: batch_totals is orders -> {
  group_by: batch
  aggregate:
    order_count is count()
    total_amount is amount.sum()
}
```

## Publish

Build 1 SEEDS: no boundary is recorded yet, so this is the ordinary full build,
and it records `covered_through = 2` (the frontier of what it just materialized).

## SQL seeded table

The materialized table holds both batches.

```sql
SELECT batch, order_count, total_amount FROM iv_batches ORDER BY batch;
```

Expect:

| batch | order_count | total_amount |
| ----- | ----------- | ------------ |
| 1     | 2           | 150          |
| 2     | 2           | 225          |

## Mutate orders_pg.iv_orders

Three changes at once, so the delta's range boundaries are all visible: batch 2
is RESTATED (a late order lands in the batch the seed recorded), batch 3 ARRIVES,
and batch 1 is restated too (order 7), below the range any delta will read.

| order_id:int | batch:int | amount:num |
| ------------ | --------- | ---------- |
| 5            | 2         | 1000       |
| 6            | 3         | 500        |
| 7            | 1         | 1          |

## Publish

Build 2. The model is unchanged, so skip-if-unchanged would ordinarily carry the
table forward untouched — the incremental exemption is what gets this source to
the build at all. The range is `[2, 3]`: batches 2 and 3 are recomputed and
replaced.

## SQL delta advanced the same table

Batch 2 now totals 1225 ⇒ the delta rewrote it, and batch 3 arrived in the same
run, since the range includes the frontier. Batch 1 still totals 150 ⇒ this was a
delta and not a rebuild, since a rebuild recomputes the whole source and would
have brought order 7 with it. Batch 1 is below the range, so no delta reads it.

```sql
SELECT batch, order_count, total_amount FROM iv_batches ORDER BY batch;
```

Expect:

| batch | order_count | total_amount |
| ----- | ----------- | ------------ |
| 1     | 2           | 150          |
| 2     | 3           | 1225         |
| 3     | 1           | 500          |

## Publish

Build 3 changes nothing upstream, so the frontier is still `covered_through = 3`.
The range `[3, 3]` is not empty, so the refresh re-reads batch 3 and replaces it
with the same rows; batch 1 still waits for a rebuild.

## SQL nothing new left the table as it was

```sql
SELECT batch, order_count, total_amount FROM iv_batches ORDER BY batch;
```

Expect:

| batch | order_count | total_amount |
| ----- | ----------- | ------------ |
| 1     | 2           | 150          |
| 2     | 3           | 1225         |
| 3     | 1           | 500          |

## Publish (reseed)

Build 4 with `reseed` — the escape hatch for a boundary or a table that is no
longer trusted. An incremental source takes the full CTAS rebuild and its ledger
row is reset, so the whole source is recomputed from scratch.

`reseed` and not `forceRefresh`: the latter only defeats skip-if-unchanged, which
an incremental source is exempt from anyway, so it would leave this build
advancing by delta like any other. Asking for a rebuild is a separate request.

## SQL a re-seed recomputes everything

Batch 1 now holds order 7 ⇒ the whole source was recomputed rather than advanced.

```sql
SELECT batch, order_count, total_amount FROM iv_batches ORDER BY batch;
```

Expect:

| batch | order_count | total_amount |
| ----- | ----------- | ------------ |
| 1     | 3           | 151          |
| 2     | 3           | 1225         |
| 3     | 1           | 500          |

## Query batch rollup

The served query reads the rebuilt table, so it agrees with the SQL above.

```malloy
run: batch_totals -> { select: batch, total_amount; order_by: batch asc }
```

Expect:

| batch | total_amount |
| ----- | ------------ |
| 1     | 151          |
| 2     | 1225         |
| 3     | 500          |
