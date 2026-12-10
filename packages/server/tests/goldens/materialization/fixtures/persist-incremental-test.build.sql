-- fixture: persist-incremental-test: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily_orders
-- sourceID: daily_orders@<pkg>/persist_incremental_test.malloy
-- connection: duckdb
-- sourceEntityId: 6cd3f84e267911e8786dd5c6096d29018e7170ed5a6e96c7ac35b0bbdc1c2fd2
-- compiler key: bd4bf1bf66c7f354ac260bfb1ef436221f06d4b594e4f1ed2d2e98172df67aa0
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     base."category" as "category",
     COUNT(1) as "total_orders",
     COALESCE(SUM(base."amount"),0) as "total_revenue"
  FROM 'data/orders.csv' as base
  GROUP BY 1,2
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."category" as "category",
   base."total_orders" as "total_orders",
   base."total_revenue" as "total_revenue"
FROM __stage0 as base

-- generated files

-- ==== <pkg>/persist_incremental_test.malloy.materialize.malloy
##! experimental.persistence
import { daily_orders__mat__base is daily_orders } from 'persist_incremental_test.malloy'

#@ persist name="daily_orders" refresh="incremental" watermark="order_date"
source: daily_orders__mat is daily_orders__mat__base -> {
  select:
    order_date,
    category,
    total_orders,
    total_revenue
}
