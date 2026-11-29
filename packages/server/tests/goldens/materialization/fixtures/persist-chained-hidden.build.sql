-- fixture: persist-chained-hidden: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source customers_hidden
-- sourceID: customers_hidden@<pkg>/chained_hidden.malloy
-- connection: duckdb
-- sourceEntityId: e201ceaf6812d2eb1a1fd36a43cee466300f3540098013c0d0eb24d60a75f064
-- compiler key: e201ceaf6812d2eb1a1fd36a43cee466300f3540098013c0d0eb24d60a75f064 (the sourceEntityId)
-- build SQL:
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

-- generated files

-- ==== <pkg>/chained_hidden.malloy (text 1 of 2)
##! experimental.persistence
##! experimental { persistence access_modifiers }

source: raw_customers is duckdb.sql("""
  SELECT * FROM (VALUES
    (1, 'a', 'west', 10.0),
    (2, 'b', 'east', 5.0),
    (3, 'a', 'west', 7.0)
  ) AS t(id, segment, home_region, amount)
""")

// A stored parent with a hidden column and a renamed one: its table holds
// both, under the names its query gives them.
                                               
source: customers_hidden is raw_customers -> {
  select: id, segment, home_region, amount
} extend {
  rename: spend is amount
} include { internal: home_region; public: * }

// A chained child over the parent's table that reads the hidden and the
// renamed column through the parent's own text.
                                         
source: west_spend is customers_hidden extend {
  measure: west_total is spend.sum() { where: home_region = 'west' }
} -> {
  group_by: segment
  aggregate: west_total
}

#@ persist name="customers_hidden" storage=lake
source: customers_hidden__persist is customers_hidden

#@ persist name="west_spend" storage=lake
source: west_spend__persist is west_spend

-- ==== <pkg>/chained_hidden.malloy (text 2 of 2)
##! experimental.persistence
##! experimental { persistence access_modifiers }

source: raw_customers is duckdb.sql("""
  SELECT * FROM (VALUES
    (1, 'a', 'west', 10.0),
    (2, 'b', 'east', 5.0),
    (3, 'a', 'west', 7.0)
  ) AS t(id, segment, home_region, amount)
""")

// A stored parent with a hidden column and a renamed one: its table holds
// both, under the names its query gives them.
#@ persist name="customers_hidden" storage=lake
source: customers_hidden is raw_customers -> {
  select: id, segment, home_region, amount
} extend {
  rename: spend is amount
} include { internal: home_region; public: * }

// A chained child over the parent's table that reads the hidden and the
// renamed column through the parent's own text.
                                         
source: west_spend is customers_hidden extend {
  measure: west_total is spend.sum() { where: home_region = 'west' }
} -> {
  group_by: segment
  aggregate: west_total
}

#@ persist name="west_spend" storage=lake
source: west_spend__persist is west_spend
