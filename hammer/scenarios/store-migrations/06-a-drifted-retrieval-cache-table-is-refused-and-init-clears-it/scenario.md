---
id: drifted-retrieval-cache-table
tags: store-migrations, durability
package: mig
requires: store:duckdb
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A table whose shape no migration explains refuses the store, and --initialize-storage clears it

After the migrations run, every boot compares the store with the schema they
declare. A table changed by hand (here a retrieval cache table missing a column)
refuses the store with PUBLISHER_STORE_SCHEMA_MISMATCH, naming the column.
--initialize-storage rebuilds the store from the config, the drifted cache table
included, and the configured package serves again.

## Publisher

## Model mig.malloy

```malloy
source: answer is orders_pg.sql("SELECT 1 as n")
```

## Query answer

```malloy
run: answer -> { select: n }
```

Expect:

| n |
| - |
| 1 |

## Stop

## Store a retrieval cache table missing a column

```sql
DROP TABLE dimension_value_reads;
CREATE TABLE dimension_value_reads (
   environment_name VARCHAR NOT NULL, package_name VARCHAR NOT NULL,
   dimension_key VARCHAR NOT NULL, givens VARCHAR NOT NULL,
   read_key VARCHAR NOT NULL, truncated BOOLEAN NOT NULL,
   read_values VARCHAR NOT NULL,
   PRIMARY KEY (environment_name, package_name, dimension_key, givens))
```

## Restart (refused)

cites: dimension_value_reads.read_at

## Restart (init)

## Query answer (again)

Expect:

| n |
| - |
| 1 |

## Stop

## Ledger

count: all
