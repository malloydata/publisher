---
id: a-reading-through-an-intermediate-applies-the-filtered-parents-filter
tags: orchestration, chained, serve-correctness, known-red
package: frpw
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A reading through an intermediate applies the filtered parent's filter

`deals` is stored with `extend { where: not is_deleted }`; its table holds
every deal, deleted ones included, and the filter applies when the table is
read. `w` is stored over it through a `select: *` wrapper (`deals_wide is
deals -> { select: * }`), and must count only the deals the parent's own
filter admits. A chain that rebinds the parent's table without its filter
counts deleted deals and reports `reused`. The other readings (an extension,
a rename, a direct read) are `every-reading-of-a-filtered-parent-applies-its-filter`.

Not deleted: 100 + 200 + 50 = 350. All rows: 1350.

## Publisher

## Data orders_pg.frpw_deals

| deal_id:int | amount:num | is_deleted:bool | is_open:bool |
| ----------- | ---------- | --------------- | ------------ |
| 1           | 100        | false           | true         |
| 2           | 200        | false           | true         |
| 3           | 50         | false           | false        |
| 4           | 1000       | true            | true         |

## Model frpw.malloy

```malloy
##! experimental.persistence

source: t is orders_pg.table('public.frpw_deals')

#@ persist name="frpw_deals_t"
source: deals is t -> { select: * } extend {
  where: not is_deleted
}

source: deals_wide is deals -> { select: * }

#@ persist name="frpw_w"
source: w is deals_wide -> { aggregate: total is amount.sum() }
```

## Publish (known-red=upstreams)

expect binding: deals -> orders_pg
expect upstreams: w -> reused

## Query w

```malloy
run: w -> { select: total }
```

Expect:

| total:num |
| --------- |
| 350       |

## Operator orders_pg

The parent's table holds the deleted deal: the filter is a reading, not a
property of the rows.

```sql
SELECT count(*) AS n FROM frpw_deals_t;
```

Expect:

| n:int |
| ----- |
| 4     |

## Note (since=2026-12-12)

> known-red since 93af227d7a (#2395, `#@ persist` on a source is a synonym of
> `#(materialize)`), tracked by issue #2635. A `#@ persist` downstream that reads
> its stored parent through a named, non-stored, query-shaped intermediate
> (such as `mid is up -> { select: * }`) is recomputed from the warehouse instead of built
> over the parent's table, and strict does not refuse it. The docs promise the
> parent's table is read (materialization-migration.md "What builds the same";
> materialization.md "Every build is strict"), so the checks here assert that
> rule unchanged; only the steps marked `(known-red)` may fail. Retire the tag
> and the marks when #2635 is fixed and the scenario reports
> FIXED.
