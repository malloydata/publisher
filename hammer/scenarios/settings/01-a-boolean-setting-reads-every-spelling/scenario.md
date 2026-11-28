---
id: boolean-setting-spellings
tags: config, settings
package: sbs
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A boolean setting reads every spelling, any case

The settings registry reads every boolean setting with one reader: `true/false`,
`1/0`, `yes/no` and `on/off`, in any case (docs/configuration.md). This holds it
end to end, on a setting fixed at process start: `PUBLISHER_FROZEN_CONFIG`
spelled `Yes` makes a publisher refuse a publish through the API, and spelled
`OFF` lets the same publish through.

Package versioning is off on both publishers: `## Republish` re-publishes in place (`POST /packages` with no location), which a versioned package refuses with `PACKAGE_IS_VERSIONED`. This scenario is about how a boolean setting is read, not versions.

## Publisher frozen

- PUBLISHER_PACKAGE_VERSIONING: off
- PUBLISHER_FROZEN_CONFIG: Yes

## Data orders_pg.sbs_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-02      | 200        |

## Model sbs.malloy

```malloy
source: orders is orders_pg.table('public.sbs_orders')
```

## Republish refused sbs

`Yes` is on: the config is frozen, so the publish is refused.

cites: frozenConfig

## Publisher open

- PUBLISHER_PACKAGE_VERSIONING: off
- PUBLISHER_FROZEN_CONFIG: OFF

## Republish sbs

`OFF` is off: the same package publishes.
