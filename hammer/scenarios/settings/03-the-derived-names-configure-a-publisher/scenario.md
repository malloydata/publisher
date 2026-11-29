---
id: derived-setting-names
tags: config, settings
package: sdn
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A publisher configured by a derived name behaves as by the config file

Step 2 of the configuration design gives every setting a name derived from its
key: `frozenConfig`, which only `publisher.config.json` could set, is also
`PUBLISHER_FROZEN_CONFIG`. The harness already starts every publisher by the
derived names (`--root`, `--mcp-port`, `PUBLISHER_HOST`); this one sets a switch
only by its derived variable, and checks it does what the file key does: a
frozen config refuses a publish through the API.

Package versioning is off on both publishers: `## Republish` re-publishes in place (`POST /packages` with no location), which a versioned package refuses with `PACKAGE_IS_VERSIONED`. This scenario is about the setting's name, not versions.

## Publisher frozen

- PUBLISHER_PACKAGE_VERSIONING: off
- PUBLISHER_FROZEN_CONFIG: true

## Data orders_pg.sdn_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-02      | 200        |

## Model sdn.malloy

```malloy
source: orders is orders_pg.table('public.sdn_orders')
```

## Republish refused sdn

The derived name freezes the config: the publish is refused.

cites: frozenConfig

## Publisher open

- PUBLISHER_PACKAGE_VERSIONING: off
- PUBLISHER_FROZEN_CONFIG: false

## Republish sdn

And off: the same package publishes.
