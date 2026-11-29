---
id: a-parameterized-persist-source-plans-with-its-defaults
tags: build-plan
package: ppd
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A parameterized `#@ persist` source plans with its defaults written through

The persist leg compiles a build source for each persisted source in a companion
of its declaring file. A parameterized source's build source forwards every
parameter with its type and default, a date and a timestamp default included, so
the source plans at the address Malloy keys it by, and a parameter with a
default plans in a `storage=` destination too. One with no default is unbound,
and in a `storage=` destination is refused `free_parameter`, as before: there is
no single relation to store.

## Publisher

- PERSIST_STORAGE_MODE: on

## Data orders_pg.ppd_orders

| order_id:int | region:text | order_date:date | amount:num |
| ------------ | ----------- | --------------- | ---------- |
| 1            | east        | 2026-01-01      | 100        |
| 2            | west        | 2026-01-01      | 50         |
| 3            | east        | 2026-01-02      | 200        |

## Model ppd.malloy

```malloy
##! experimental { persistence parameters }

source: orders is orders_pg.table('public.ppd_orders')

#@ persist name="ppd_by_region"
source: by_region(since::date is @2026-01-01, at::timestamp is @2026-01-01 00:00:00) is orders -> {
  group_by: region
  aggregate: total is amount.sum()
}

#@ persist name="ppd_lake" storage=lake
source: by_region_lake(since::date is @2026-01-01) is orders -> {
  group_by: region
  aggregate: total is amount.sum()
}

#@ persist name="ppd_unbound" storage=lake
source: by_region_unbound(tenant::string) is orders -> {
  group_by: region
  aggregate: total is amount.sum()
}
```

## Publish

## Build targets

Expect:

| source         | writes        |
| -------------- | ------------- |
| by_region      | ppd_by_region |
| by_region_lake | ppd_lake      |

## Build refusals

Expect:

| source            | tier    | reason         |
| ----------------- | ------- | -------------- |
| by_region_unbound | storage | free_parameter |

## Query by_region

```malloy
run: by_region -> { select: region, total; order_by: region }
```

Expect:

| region | total:num |
| ------ | --------- |
| east   | 300       |
| west   | 50        |

## Query by_region_lake

```malloy
run: by_region_lake -> { select: region, total; order_by: region }
```

Expect:

| region | total:num |
| ------ | --------- |
| east   | 300       |
| west   | 50        |

## Query by_region_unbound

Answered live, with the argument the query supplies.

```malloy
run: by_region_unbound(tenant is 'a') -> { select: region, total; order_by: region }
```

Expect:

| region | total:num |
| ------ | --------- |
| east   | 300       |
| west   | 50        |
