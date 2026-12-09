-- fixture: persist-test: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source order_summary
-- sourceID: order_summary@<pkg>/persist_test.malloy
-- connection: duckdb
-- sourceEntityId: fe3ccaa32921132a9eeda4f81bedc33ab70b928054177ea9c7f95732b70eaff9
-- compiler key: f99df08ebace64f0c18b9b9015613e5a168b0ad38bf7a246b73c16136198bc0e
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."category" as "category",
     COUNT(1) as "total_orders",
     COALESCE(SUM(base."amount"),0) as "total_revenue"
  FROM 'data/orders.csv' as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."category" as "category",
   base."total_orders" as "total_orders",
   base."total_revenue" as "total_revenue"
FROM __stage0 as base

-- generated files

-- ==== <pkg>/persist_test.malloy
##! experimental.persistence

source: raw_orders is duckdb.table('data/orders.csv')

                               
source: order_summary is raw_orders -> {
  group_by: category
  aggregate:
    total_orders is count()
    total_revenue is amount.sum()
}

-- ==== <pkg>/persist_test.malloy.materialize.malloy
##! experimental.persistence
import { order_summary__mat__base is order_summary } from 'persist_test.malloy'

#@ persist name="order_summary"
source: order_summary__mat is order_summary__mat__base -> {
  select:
    category,
    total_orders,
    total_revenue
}
