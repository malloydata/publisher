---
id: a-join-to-a-materialized-grant-table-serves-per-user
tags: serve-correctness, givens, security
package: pvj
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A join to a materialized grant table answers per user from one artifact

The visibility idiom: `opps` is scoped to the caller's org, and joins `grants`,
a table scoped to the caller's org AND user. A dimension decides what the caller
may see by null-checking the join. Both sources are materialized, each once for
every tenant.

Neither artifact is filtered by user. `opps`'s build is its relation alone — a
persisted source's joins and dimensions are not in its build — and `grants`
leaves its extend-block `where:` out like any other. At read, the served copy
re-roots `grants` with its `where:` kept, bound to the caller's values, and keeps
the join on `opps` as written, reading that re-rooted `grants`. So the `visible`
dimension is evaluated over exactly the grant rows the live query would join, and
two users of the same org get different answers from the same two tables.

Nothing about the join is in a stored table, so the database tier serves it
whatever its target is: a persisted grant table, as here, re-rooted with its
`where:` kept; one refined inline or not persisted, read live beside `opps`'s
table in the same warehouse; or a given in the join's `on:`, evaluated per
caller at read. Each answers every caller as live does
(`persist_join_given_scoped_target.component.spec.ts` checks every shape, row by
row, per caller).

A query reads its stored tables all together or not at all
([A query over several stored tables](../../../../docs/materialization.md#a-query-over-several-stored-tables)).
Once the grant table is past its bound, a query that joins it reads `opps` live
too, and each caller still sees only what the live grants allow. A query that
does not reach the grant table keeps its own table.

## Publisher

## Data orders_pg.pvj_opps

Opp 1 is unrestricted. Opps 2 and 3 are restricted in org 1; opp 4 is org 2's.

| opp_id:int | org_id:int | restricted:int | amount:num |
| ---------- | ---------- | -------------- | ---------- |
| 1          | 1          | 0              | 100        |
| 2          | 1          | 1              | 200        |
| 3          | 1          | 1              | 400        |
| 4          | 2          | 1              | 800        |

## Data orders_pg.pvj_grants

User 7 may see opp 2; user 8 may see opps 2 and 3; user 9 may see opp 4.

| org_id:int | user_id:int | opp_id:int |
| ---------- | ----------- | ---------- |
| 1          | 7           | 2          |
| 1          | 8           | 2          |
| 1          | 8           | 3          |
| 2          | 9           | 4          |

## Data orders_pg.pvj_accounts

| account_id:int | org_id:int |
| -------------- | ---------- |
| 1              | 1          |
| 2              | 1          |
| 3              | 2          |

## Model pvj.malloy

```malloy
##! experimental.persistence
##! experimental.givens

given:
  ORG_ID  :: number is 1
  USER_ID :: number is 7

source: raw_opps is orders_pg.sql('SELECT opp_id, org_id, restricted, amount FROM public.pvj_opps')
source: raw_grants is orders_pg.sql('SELECT org_id, user_id, opp_id FROM public.pvj_grants')
source: raw_accounts is orders_pg.sql('SELECT account_id, org_id FROM public.pvj_accounts')

#(materialize) name="pvj_accounts_t"
source: accounts is raw_accounts -> { select: * } extend {
  where: org_id = $ORG_ID
  measure: account_count is count()
}

#(materialize) name="pvj_grants_t" freshness.window="1h" freshness.fallback="live"
source: grants is raw_grants -> { select: * } extend {
  where: org_id = $ORG_ID and user_id = $USER_ID
}

#(materialize) name="pvj_opps_t"
source: opps is raw_opps -> { select: * } extend {
  where: org_id = $ORG_ID
  join_one: g is grants on opp_id = g.opp_id
  dimension: visible is restricted = 0 or g.opp_id is not null
  measure:
    visible_amount is amount.sum() { where: visible }
    hidden is count() { where: not visible }
    total_amount is amount.sum()
}
```

## Publish

expect binding: opps -> orders_pg
expect binding: grants -> orders_pg
expect binding: accounts -> orders_pg

## Operator orders_pg

One table per source, holding every org's and every user's rows.

```sql
SELECT (SELECT count(*) FROM pvj_opps_t) AS opps, (SELECT count(*) FROM pvj_grants_t) AS grants;
```

Expect:

| opps:int | grants:int |
| -------- | ---------- |
| 4        | 4          |

## SQL what each user may see

The rule, stated in the source warehouse: an opp is visible when unrestricted or
granted to the caller.

```sql
SELECT u.org_id, u.user_id, sum(o.amount) AS visible_amount
FROM (SELECT DISTINCT org_id, user_id FROM pvj_grants) u
JOIN pvj_opps o ON o.org_id = u.org_id
WHERE o.restricted = 0
   OR EXISTS (SELECT 1 FROM pvj_grants g WHERE g.org_id = u.org_id AND g.user_id = u.user_id AND g.opp_id = o.opp_id)
GROUP BY u.org_id, u.user_id ORDER BY u.org_id, u.user_id;
```

Expect:

| org_id:int | user_id:int | visible_amount:num |
| ---------- | ----------- | ------------------ |
| 1          | 7           | 300                |
| 1          | 8           | 700                |
| 2          | 9           | 800                |

## Query user 7 sees

Opp 1 and the granted opp 2. One of org 1's opps stays hidden.

```malloy
run: opps -> { aggregate: visible_amount, hidden }
```

givens: ORG_ID=1; USER_ID=7
servedFrom: database

Expect:

| visible_amount:num | hidden:int |
| ------------------ | ---------- |
| 300                | 1          |

## Query user 8 sees

The same org, the same two artifacts, a different user: nothing hidden. 300 here
would mean the grant table's user term was not re-applied per caller.

```malloy
run: opps -> { aggregate: visible_amount, hidden }
```

givens: ORG_ID=1; USER_ID=8
servedFrom: database

Expect:

| visible_amount:num | hidden:int |
| ------------------ | ---------- |
| 700                | 0          |

## Query user 9 sees

Another org. Never org 1's rows: `opps`'s own org term excludes them before the
join is reached.

```malloy
run: opps -> { aggregate: visible_amount, hidden }
```

givens: ORG_ID=2; USER_ID=9
servedFrom: database

Expect:

| visible_amount:num | hidden:int |
| ------------------ | ---------- |
| 800                | 0          |

## Query a user asking outside their org

User 7 holds no grant in org 2, so org 2's one restricted opp is hidden from them.
800 would mean a grant from another caller reached this one.

```malloy
run: opps -> { aggregate: visible_amount, hidden }
```

givens: ORG_ID=2; USER_ID=7
servedFrom: database

Expect:

| visible_amount:num | hidden:int |
| ------------------ | ---------- |
| 0                  | 1          |

## Mutate orders_pg.pvj_grants

User 7's grant on opp 2 is revoked in the warehouse.

```sql
DELETE FROM pvj_grants WHERE user_id = 7 AND opp_id = 2;
```

## Mutate orders_pg.pvj_opps

Opp 1's amount changes too, so that each answer says where both tables were read
from. For user 7: 300 is both stored, 150 both live, 100 stored opps under live
grants, 350 live opps under stored grants.

```sql
UPDATE pvj_opps SET amount = 150 WHERE opp_id = 1;
```

## Query user 7 sees (again)

Still 300: the grant table's artifact still holds the revoked grant, and a live
recompute would answer 150. This is the property an author trades for the tier —
a revocation is visible only once the grant table rebuilds, so the grant table's
freshness window is the revocation latency.

```malloy
run: opps -> { aggregate: visible_amount, hidden }
```

givens: ORG_ID=1; USER_ID=7
servedFrom: database

Expect:

| visible_amount:num | hidden:int |
| ------------------ | ---------- |
| 300                | 1          |

## Manifest pvj

The host keeps all three bound, and gives `grants` data as of 2020: past the
bound its declared 1h window gives, so the grant table has expired. Its declared
fallback is live.

- opps -> pvj_opps_t
- grants -> pvj_grants_t (asof=2020-01-01T00:00:00Z)
- accounts -> pvj_accounts_t

## Query user 7 sees, with the grant table expired

One choice is made for the whole query: with `grants` expired, `opps` is read live
as well, although its own table is good. Both changes above have landed: 150, and
two opps hidden. 300 or 350 would mean the expired grants were still honored; 100
would mean stored opps were judged by live grants, a mix of two moments.

```malloy
run: opps -> { aggregate: visible_amount, hidden }
```

givens: ORG_ID=1; USER_ID=7

Expect:

| visible_amount:num | hidden:int |
| ------------------ | ---------- |
| 150                | 2          |

## Query user 8 sees, with the grant table expired

The same org, live: user 8 still holds both grants, so nothing is hidden. 150
would mean the caller's user was lost on the way to the live grants.

```malloy
run: opps -> { aggregate: visible_amount, hidden }
```

givens: ORG_ID=1; USER_ID=8

Expect:

| visible_amount:num | hidden:int |
| ------------------ | ---------- |
| 750                | 0          |

## Query a user asking outside their org, with the grant table expired

User 7 holds no grant in org 2, live as from the tables. 800 would mean a grant
from another caller reached this one; anything from org 1 would mean `opps` lost
its org term.

```malloy
run: opps -> { aggregate: visible_amount, hidden }
```

givens: ORG_ID=2; USER_ID=7

Expect:

| visible_amount:num | hidden:int |
| ------------------ | ---------- |
| 0                  | 1          |

## Query accounts, with the grant table expired

`accounts` does not reach the grant table, and its own table is good, so that
table answers. An expired table sends live only the queries that read it.

```malloy
run: accounts -> { aggregate: account_count }
```

givens: ORG_ID=1; USER_ID=7
servedFrom: database

Expect:

| account_count:int |
| ----------------- |
| 2                 |
