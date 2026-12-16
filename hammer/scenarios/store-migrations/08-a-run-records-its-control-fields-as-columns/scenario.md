---
id: run-control-columns
tags: store-migrations, v1-columns
package: v1r
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A run records its trigger, mode and scope as columns, beside its metadata

A run's control fields are columns (migration 0027), written on create from
what the run's metadata carries, which still holds them for the release before.
An on-demand build of a package is `trigger` `on_demand`, `mode` `auto`,
`scope` `package`: each column the value its metadata carries.

## Publisher

## Data orders_pg.v1r_orders

| order_id:int | amount:num |
| ------------ | ---------- |
| 1            | 10         |
| 2            | 20         |

## Model v1r/v1r.malloy

```malloy
#(materialize)
source: totals is orders_pg.sql("SELECT sum(amount) AS total FROM v1r_orders")
```

## Publish v1r

## Stop

## Rows the run's control fields

```sql
SELECT trigger, mode, scope,
       trigger = json_extract_string(metadata, '$.trigger') AS trigger_as_metadata,
       mode = json_extract_string(metadata, '$.mode') AS mode_as_metadata,
       scope = json_extract_string(metadata, '$.scope') AS scope_as_metadata
FROM materializations WHERE package_name = 'v1r'
```

Expect:

| trigger   | mode | scope   | trigger_as_metadata | mode_as_metadata | scope_as_metadata |
| --------- | ---- | ------- | ------------------- | ---------------- | ----------------- |
| on_demand | auto | package | true                | true             | true              |
