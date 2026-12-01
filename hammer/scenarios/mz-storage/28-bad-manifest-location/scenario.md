---
id: bad-manifest-location
tags: orchestration, resilience
package: bml
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# An unreachable manifestLocation is refused on PATCH without disturbing what serves, and degrades to live on load

A host can name a `manifestLocation` the publisher cannot fetch in two ways, and
the publisher answers them differently on purpose (#2020, #2025):

1. **A PATCH naming it is refused.** The orchestrator binds a `file://` URI with
   nothing at it. The PATCH answers 400 `MANIFEST_NOT_FOUND` and applies nothing:
   `manifestLocation` and `manifestBindingStatus` stay what they were, and the
   package keeps serving the snapshot it served. The host is told at once rather
   than finding out from the data.
2. **A load that cannot fetch it degrades to live.** A real manifest is bound,
   then its file disappears from the store. Nothing changes until the next load:
   the restart cannot fetch the persisted `manifestLocation`, so the package
   still loads, serves live, and reports `bind_failed` on its `/status` entry.

Either way the package serves: never a 5xx, and never a package that will not
load, because of a manifest the host cannot reach.

## Publisher

## Data orders_pg.bml_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-01      | 50         |
| 3            | 2026-01-02      | 200        |

## Model bml.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.bml_orders')

#@ persist name="bml_daily" storage=lake
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}
```

## Publish

expect binding: daily -> lake

## Query rollup

```malloy
run: daily -> { select: order_date, total_amount; order_by: order_date asc }
```

Expect:

| order_date | total_amount |
| ---------- | ------------ |
| 2026-01-01 | 150          |
| 2026-01-02 | 200          |

## Mutate orders_pg.bml_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 99           | 2026-01-01      | 1000       |

## Query rollup (again)

Stale ⇒ served from the storage snapshot (the publisher's local-store rebind).

Expect:

| order_date | total_amount |
| ---------- | ------------ |
| 2026-01-01 | 150          |
| 2026-01-02 | 200          |

## Bind bml (bad)

The orchestrator PATCHes an unreachable `manifestLocation` while the package is
serving. The step asserts the refusal (400 `MANIFEST_NOT_FOUND`) and that the
package's `manifestLocation` and `manifestBindingStatus` are what they were
before the PATCH.

## Query rollup (again)

Still stale (`150`) ⇒ the refused PATCH left the local-store snapshot serving.

Expect:

| order_date | total_amount |
| ---------- | ------------ |
| 2026-01-01 | 150          |
| 2026-01-02 | 200          |

## Bind bml

Now bind a real manifest: the package's own latest build, through
`manifestLocation`.

## Binding bml

status: bound

## Query rollup (again)

The bound manifest names the same snapshot, so still `150`.

Expect:

| order_date | total_amount |
| ---------- | ------------ |
| 2026-01-01 | 150          |
| 2026-01-02 | 200          |

## Bind bml (lost)

The manifest store loses that file. No PATCH: the package still names it.

## Restart

Reboot with the now-unreachable `manifestLocation` persisted. The load cannot
fetch it, and there is no binding in memory to keep.

## Query rollup (again)

Live ⇒ reflects the mutation (`1150`): the package loaded and answers rather
than erroring.

Expect:

| order_date | total_amount |
| ---------- | ------------ |
| 2026-01-01 | 1150         |
| 2026-01-02 | 200          |

## Binding bml

The degraded load says so on the package's `/status` entry.

status: bind_failed
