-- fixture: persist-chained-hidden: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source customers_hidden
-- sourceID: customers_hidden@<pkg>/chained_hidden.malloy
-- connection: duckdb
-- sourceEntityId: 946ecab8d076fbfc4328d92d8d936cfd6df65ea15edf1fee6b0efe8e2ecf96b4
-- compiler key: eff691955fecf888733daa95b379446342a3e989d82016366f13b1337a1b3f35
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."id" as "id",
     base."segment" as "segment",
     base."home_region" as "home_region",
     base."amount" as "amount"
  FROM (
    SELECT * FROM (VALUES
      (1, 'a', 'west', 10.0),
      (2, 'b', 'east', 5.0),
      (3, 'a', 'west', 7.0)
    ) AS t(id, segment, home_region, amount)
  ) as base
)
SELECT 
   base."id" as "id",
   base."segment" as "segment",
   base."home_region" as "home_region",
   base."amount" as "spend"
FROM __stage0 as base

-- ==== source west_spend
-- sourceID: west_spend@<pkg>/chained_hidden.malloy
-- connection: duckdb
-- reads: customers_hidden@<pkg>/chained_hidden.malloy
-- sourceEntityId: cd9336c15efa0c092d5b96ad4f94a916de3b977d592066d3c5ea099f14b15b5c
-- compiler key: 514b86c0c5fbc452efea3ec53d4491c8f15139dc9022981ca4acc8dde5923329
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."id" as "id",
     base."segment" as "segment",
     base."home_region" as "home_region",
     base."amount" as "amount"
  FROM (
    SELECT * FROM (VALUES
      (1, 'a', 'west', 10.0),
      (2, 'b', 'east', 5.0),
      (3, 'a', 'west', 7.0)
    ) AS t(id, segment, home_region, amount)
  ) as base
)
, __stage1 AS (
  SELECT 
     base."id" as "id",
     base."segment" as "segment",
     base."home_region" as "home_region",
     base."amount" as "spend"
  FROM __stage0 as base
)
, __stage2 AS (
  SELECT 
     base."segment" as "segment",
     COALESCE(SUM(CASE WHEN base."home_region"='west' THEN base."spend" END),0) as "west_total"
  FROM __stage1 as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."segment" as "segment",
   base."west_total" as "west_total"
FROM __stage2 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     base."segment" as "segment",
     COALESCE(SUM(CASE WHEN base."home_region"='west' THEN base."spend" END),0) as "west_total"
  FROM built.customers_hidden as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."segment" as "segment",
   base."west_total" as "west_total"
FROM __stage0 as base

-- generated files

-- ==== <pkg>/chained_hidden.malloy.0.materialize-build.malloy
##! experimental.access_modifiers
##! experimental { persistence access_modifiers }

source: raw_customers is duckdb.sql("""
  SELECT * FROM (VALUES
    (1, 'a', 'west', 10.0),
    (2, 'b', 'east', 5.0),
    (3, 'a', 'west', 7.0)
  ) AS t(id, segment, home_region, amount)
""")

// A stored parent with a hidden column and a renamed one: its table holds
// both, under the names its query gives them, in its own warehouse.
#(materialize) name="customers_hidden"
source: customers_hidden is raw_customers -> {
  select: id, segment, home_region, amount
} extend {
  rename: spend is amount
} include { public: home_region; public: * } include { public: * }

// A chained child over the parent's table that reads the hidden and the
// renamed column through the parent's own text.
#(materialize) name="west_spend"
source: west_spend is customers_hidden extend {
  measure: west_total is spend.sum() { where: home_region = 'west' }
} -> {
  group_by: segment
  aggregate: west_total
}

-- ==== <pkg>/chained_hidden.malloy.0.materialize-level.malloy
##! experimental.persistence
import { customers_hidden__mat__base is customers_hidden } from 'chained_hidden.malloy.0.materialize-build.malloy'

#@ persist name="customers_hidden"
source: customers_hidden__mat is customers_hidden__mat__base -> {
  select:
    id,
    segment,
    home_region,
    spend
}

-- ==== <pkg>/chained_hidden.malloy.1.materialize-build.malloy
##! experimental { persistence access_modifiers }

import { customers_hidden__mat } from 'chained_hidden.malloy.0.materialize-level.malloy'
source: raw_customers is duckdb.sql("""
  SELECT * FROM (VALUES
    (1, 'a', 'west', 10.0),
    (2, 'b', 'east', 5.0),
    (3, 'a', 'west', 7.0)
  ) AS t(id, segment, home_region, amount)
""")

// A stored parent with a hidden column and a renamed one: its table holds
// both, under the names its query gives them, in its own warehouse.
#(materialize) name="customers_hidden"
source: customers_hidden is customers_hidden__mat

// A chained child over the parent's table that reads the hidden and the
// renamed column through the parent's own text.
#(materialize) name="west_spend"
source: west_spend is customers_hidden extend {
  measure: west_total is spend.sum() { where: home_region = 'west' }
} -> {
  group_by: segment
  aggregate: west_total
}

-- ==== <pkg>/chained_hidden.malloy.1.materialize-level.malloy
##! experimental.persistence
import { west_spend__mat__base is west_spend } from 'chained_hidden.malloy.1.materialize-build.malloy'

#@ persist name="west_spend"
source: west_spend__mat is west_spend__mat__base -> {
  select:
    segment,
    west_total
}

-- ==== <pkg>/chained_hidden.malloy.materialize.malloy
##! experimental.persistence
import { customers_hidden__mat } from 'chained_hidden.malloy.0.materialize-level.malloy'
import { west_spend__mat } from 'chained_hidden.malloy.1.materialize-level.malloy'
