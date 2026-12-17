---
id: versions-seq-and-lineage
tags: store-migrations, v1-columns
package: v1c
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A package's versions number in publish order, and a row the release before wrote takes no number

Each publish takes the package's highest `seq` plus one, as a `publish` with no
parent, unpinned (migration 0025). After a rollback, the release before inserts
a version with no `seq`; the next publish still takes the highest the package
has, so numbers stay unique (migration 0026's unique index).

## Publisher

## Model anchor/anchor.malloy

```malloy
source: anchor is orders_pg.sql("SELECT 0 as n")
```

## Version v1c@1.0.0

```malloy
source: answer is orders_pg.sql("SELECT 1 as n")
```

## Version v1c@1.0.1

```malloy
source: answer is orders_pg.sql("SELECT 2 as n")
```

## Version v1c@1.0.2

```malloy
source: answer is orders_pg.sql("SELECT 3 as n")
```

## Stop

## Rows versions in publish order

```sql
SELECT version_id AS version, seq, origin, parent_version AS parent, pinned
FROM versions WHERE package_name = 'v1c' ORDER BY seq
```

Expect:

| version | seq | origin  | parent | pinned |
| ------- | --- | ------- | ------ | ------ |
| 1.0.0   | 1   | publish |        | false  |
| 1.0.1   | 2   | publish |        | false  |
| 1.0.2   | 3   | publish |        | false  |

## Store the latest version as the release before inserts it after a rollback

```sql
UPDATE versions SET seq = NULL WHERE package_name = 'v1c' AND version_id = '1.0.2'
```

## Restart

## Version v1c@1.0.3

```malloy
source: answer is orders_pg.sql("SELECT 4 as n")
```

## Stop

## Rows the next publish takes the highest number plus one

```sql
SELECT version_id AS version, seq FROM versions
WHERE package_name = 'v1c' ORDER BY version_id
```

Expect:

| version | seq |
| ------- | --- |
| 1.0.0   | 1   |
| 1.0.1   | 2   |
| 1.0.2   |     |
| 1.0.3   | 3   |
