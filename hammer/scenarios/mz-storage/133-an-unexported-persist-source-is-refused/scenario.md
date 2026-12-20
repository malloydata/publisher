---
id: an-unexported-persist-source-is-refused
tags: build-plan
package: uxp
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# An unexported `#(materialize)` source is refused

A generated build imports a stored source from its file, so a stored source
must be exported by its file. `export { r }` leaves `q` out: `q` is refused
(`generated_build_failed`, naming the list) and answered live; `r` plans.

## Publisher

## Data orders_pg.uxp_orders

| order_id:int | region:text | order_date:date | amount:num |
| ------------ | ----------- | --------------- | ---------- |
| 1            | east        | 2026-01-01      | 100        |
| 2            | west        | 2026-01-01      | 50         |
| 3            | east        | 2026-01-02      | 200        |

## Model uxp.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.uxp_orders')

#(materialize) name="uxp_q"
source: q is orders -> { group_by: region }

#(materialize) name="uxp_r"
source: r is orders -> { group_by: order_date }

export { r }
```

## Publish

## Build targets

Expect:

| source | writes |
| ------ | ------ |
| r      | uxp_r  |

## Build refusals

Expect:

| source | tier     | reason                 |
| ------ | -------- | ---------------------- |
| q      | database | generated_build_failed |

## Query r

```malloy
run: r -> { select: order_date; order_by: order_date }
```

Expect:

| order_date |
| ---------- |
| 2026-01-01 |
| 2026-01-02 |

## Query q

Refused at plan, so answered live.

```malloy
run: q -> { select: region; order_by: region }
```

Expect:

| region |
| ------ |
| east   |
| west   |
