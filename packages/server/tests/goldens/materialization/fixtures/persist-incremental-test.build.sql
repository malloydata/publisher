-- fixture: persist-incremental-test: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily_orders
-- sourceID: daily_orders@<pkg>/persist_incremental_test.malloy
-- connection: duckdb
-- sourceEntityId: f3f01b69de677fc0ab74689120a5a4eafcfe3d520226bfcb7f689e3f871bd560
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
