---
id: a-database-name-in-a-missing-schema-warns-and-fails-its-build
tags: naming, build-plan, operator
package: cnf
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A database `name=` in a schema that does not exist warns at publish and fails its build

A database `#(materialize)` is built in its own warehouse, at its
`name=`. No build creates the schema a `name=` names: its owner does. A
published version's plan does not depend on what the warehouse holds when it
loads, so a missing schema leaves the source in the plan. The publish warns
`materialize-not-built`, naming the schema and the fix, and the source answers
live. A build checks the schema before it writes, and fails naming it. Once the
operator creates the schema, the next build writes there, with no reload.

Proves, against a real Postgres warehouse:

- the source is in the build plan, and is not refused;
- the package warns, naming the schema, and the source answers live;
- a build fails with Publisher's own message, naming the schema;
- after the operator creates the schema, the same server builds the table into
  it, with no restart.

## Publisher

## Data orders_pg.cnf_orders

| order_id:int | order_date:date | amount:num |
| ------------ | --------------- | ---------- |
| 1            | 2026-01-01      | 100        |
| 2            | 2026-01-01      | 50         |
| 3            | 2026-01-02      | 200        |

## Model cnf.malloy

```malloy
##! experimental.persistence

source: orders is orders_pg.table('public.cnf_orders')

#(materialize) name="cnf_reports.daily_orders"
source: daily_orders is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}
```

## Build targets

The plan keeps the source.

Expect:

| source       | writes                   |
| ------------ | ------------------------ |
| daily_orders | cnf_reports.daily_orders |

## Build refusals

Expect:

| source |
| ------ |

## Warns

cites: cnf_reports

## Query rollup

No table is built, so it is answered live.

```malloy
run: daily_orders -> { select: order_date, total_amount; order_by: order_date asc }
```

Expect:

| order_date | total_amount |
| ---------- | ------------ |
| 2026-01-01 | 150          |
| 2026-01-02 | 200          |

## Build refused

cites: its name= places its table in schema

## Operator orders_pg

The operator provisions the schema in the warehouse.

```sql
CREATE SCHEMA IF NOT EXISTS cnf_reports;
```

## Publish

The same server, not restarted, builds it.

## Operator orders_pg

The table is in the schema its `name=` names.

```sql
SELECT order_date::text AS order_date, total_amount::int AS total_amount
FROM cnf_reports.daily_orders ORDER BY order_date;
```

Expect:

| order_date | total_amount:int |
| ---------- | ---------------- |
| 2026-01-01 | 150              |
| 2026-01-02 | 200              |
