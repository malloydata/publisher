---
id: incremental-delta-reads-late-rows
tags: build-control, incremental
package: ivl
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A delta writes a row that lands late, and counts one it cannot reach


A `timestamp` watermark's delta starts at the newest watermark the TABLE holds
at or below the boundary the previous run recorded, and reads through the
source's newest value. A row stamped before the previous run but loaded after
it is above that start, so it is read however late it lands.

A row stamped below even that point is out of every delta's reach. The run
counts it (`lateRows` on its manifest entry, a `persist-incremental-late-rows`
warning on the package), and a `reseed` recovers it. (`lookback=`, which starts
deltas far enough back to read such rows themselves, is
`incremental-delta-lookback`.)

The recorded boundary of a zone-less `timestamp` is capped at the run's clock
less twelve hours, so a row stamped within half a day of a run is read again by
the next one. The rows here are stamped days apart, so where each delta starts
is decided by the stored rows and not by that cap. The timestamps are relative
to the clock (`now()` in UTC).

## Publisher

## Data orders_pg.ivl_events

| id:int | amount:num | loaded_at:timestamp |
| ------ | ---------- | ------------------- |
| 1      | 10         | null                |
| 2      | 20         | null                |

## Mutate orders_pg.ivl_events

Stamped three and two days ago, well before the first run.

```sql
UPDATE ivl_events SET loaded_at = (now() AT TIME ZONE 'UTC') - INTERVAL '3 days' WHERE id = 1;
UPDATE ivl_events SET loaded_at = (now() AT TIME ZONE 'UTC') - INTERVAL '2 days' WHERE id = 2;
```

## Model ivl.malloy

```malloy
##! experimental.persistence

source: ev is orders_pg.table('public.ivl_events')

#@ persist name="ivl_rows" refresh="incremental" watermark="loaded_at" merge_key="id"
source: events is ev -> { select: id, amount, loaded_at }
```

## Publish

Build 1 seeds both rows. Its boundary is the newest stored row, two days ago.

## Mutate orders_pg.ivl_events

**The late row.** Row 3 is stamped thirty-six hours ago: above the newest stored
row, below build 1's start. It lands only now. Row 9 is stamped tomorrow: a delta
reads through the source's newest value, so it is copied at once, but the
boundary a run records never passes its clock, so row 9 moves no delta's start.

```sql
INSERT INTO ivl_events (id, amount, loaded_at) VALUES (3, 300, (now() AT TIME ZONE 'UTC') - INTERVAL '36 hours');
INSERT INTO ivl_events (id, amount, loaded_at) VALUES (9, 900, (now() AT TIME ZONE 'UTC') + INTERVAL '1 day');
```

## Publish

Build 2 is a delta from the newest stored row, two days ago, so it reads the late
row. Had it started at build 1's start time, it would have missed it.

## SQL the delta wrote the late row

```sql
SELECT id, amount FROM ivl_rows ORDER BY id;
```

Expect:

| id | amount |
| -- | ------ |
| 1  | 10     |
| 2  | 20     |
| 3  | 300    |
| 9  | 900    |

## Query served equals live

Up to the clock.

```malloy
run: events -> { where: loaded_at < now; aggregate: n is count(), total is amount.sum() }
```

Expect:

| n | total |
| - | ----- |
| 3 | 330   |

## Mutate orders_pg.ivl_events

**A row below the newest stored one.** Stamped forty hours ago, under row 3, the
newest stored row at or below the boundary build 2 recorded, so the next delta
starts above it.

```sql
INSERT INTO ivl_events (id, amount, loaded_at) VALUES (4, 400, (now() AT TIME ZONE 'UTC') - INTERVAL '40 hours');
```

## Publish

Build 3's delta starts at row 3 and cannot reach row 4. Its late-row check finds
row 4 in the window just below the delta's start.

## Warns ivl

cites: persist-incremental-late-rows

## SQL the stored table still lacks it

```sql
SELECT id, amount FROM ivl_rows ORDER BY id;
```

Expect:

| id | amount |
| -- | ------ |
| 1  | 10     |
| 2  | 20     |
| 3  | 300    |
| 9  | 900    |

## Publish (reseed)

Build 4 rebuilds the table in full, which recovers row 4.

## SQL a reseed recovers it

```sql
SELECT count(*) AS n, sum(amount) AS total FROM ivl_rows;
```

Expect:

| n | total |
| - | ----- |
| 5 | 1630  |

## Mutate orders_pg.ivl_events

A row stamped after the newest row stored up to the clock. Row 9, stored
tomorrow's, is past the boundary build 4 recorded, so the next delta starts at
row 3 rather than at row 9 and reads this one.

```sql
INSERT INTO ivl_events (id, amount, loaded_at) VALUES (5, 500, (now() AT TIME ZONE 'UTC') - INTERVAL '30 minutes');
```

## Publish

Build 5 is a delta from row 3.

## SQL a row stamped ahead of the clock does not move the start

```sql
SELECT id, amount FROM ivl_rows ORDER BY id;
```

Expect:

| id | amount |
| -- | ------ |
| 1  | 10     |
| 2  | 20     |
| 3  | 300    |
| 4  | 400    |
| 5  | 500    |
| 9  | 900    |
