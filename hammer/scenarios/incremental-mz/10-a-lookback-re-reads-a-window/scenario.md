---
id: incremental-delta-lookback
tags: build-control, incremental
package: ivk
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# `lookback=` re-reads a window below the stored boundary

A delta of a `timestamp` watermark starts at the newest watermark its table
holds at or below the recorded boundary (`incremental-delta-reads-late-rows`), so
a row stamped below that point and loaded later is out of its reach.
`lookback="3h"` starts each delta three hours further back, and `merge_key=` matches
every row it reads again to its stored copy rather than writing it twice.

The rows are stamped days ago. A zone-less `timestamp` boundary is capped at the
run's clock less twelve hours, so with rows stamped within the last few hours
every delta would start half a day back whatever `lookback=` says; days-old rows
leave the start to the stored rows and the lookback alone.

## Publisher

## Data orders_pg.ivk_events

| id:int | amount:num | loaded_at:timestamp |
| ------ | ---------- | ------------------- |
| 1      | 10         | null                |
| 2      | 20         | null                |

## Mutate orders_pg.ivk_events

```sql
UPDATE ivk_events SET loaded_at = (now() AT TIME ZONE 'UTC') - INTERVAL '3 days' WHERE id = 1;
UPDATE ivk_events SET loaded_at = (now() AT TIME ZONE 'UTC') - INTERVAL '2 days' WHERE id = 2;
```

## Model ivk.malloy

```malloy
##! experimental.persistence

source: ev is orders_pg.table('public.ivk_events')

#(materialize) name="ivk_rows" refresh="incremental" watermark="loaded_at" merge_key="id" lookback="3h"
source: events is ev -> { select: id, amount, loaded_at }
```

## Publish

Build 1 seeds both rows. Its boundary is the newest stored row, two days ago.

## Mutate orders_pg.ivk_events

Row 3 is stamped fifty hours ago, below the newest stored row (two days ago), and
lands only now: without `lookback=` no delta would read it. Row 8 is stamped five
days ago, below even the lookback, which a delta leaves alone and a rebuild would
store, so its absence shows build 2 was a delta.

```sql
INSERT INTO ivk_events (id, amount, loaded_at) VALUES (3, 300, (now() AT TIME ZONE 'UTC') - INTERVAL '50 hours');
INSERT INTO ivk_events (id, amount, loaded_at) VALUES (8, 800, (now() AT TIME ZONE 'UTC') - INTERVAL '5 days');
```

## Publish

Build 2 is a delta from fifty-one hours ago: the newest stored row less the
lookback. It reads row 3, and row 2 again.

## SQL the lookback wrote it, and each row once

```sql
SELECT id, amount FROM ivk_rows ORDER BY id;
```

Expect:

| id | amount |
| -- | ------ |
| 1  | 10     |
| 2  | 20     |
| 3  | 300    |

## Query served equals live within four days

Row 8 is below every delta's reach, so the served table and live agree only
above it.

```malloy
run: events -> { where: loaded_at > now - 4 days; aggregate: n is count(), total is amount.sum() }
```

Expect:

| n | total |
| - | ----- |
| 3 | 330   |
