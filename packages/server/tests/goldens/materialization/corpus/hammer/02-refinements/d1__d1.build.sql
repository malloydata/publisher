-- hammer/02-refinements/d1/d1.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily_orders
-- sourceID: daily_orders@<hammer>/d1/d1.malloy
-- connection: orders_pg
-- sourceEntityId: 1c18e73bc37a3997f1734e7b211b2c2361a79eab0258860864b5de33c55d2f3d
-- compiler key: 1c18e73bc37a3997f1734e7b211b2c2361a79eab0258860864b5de33c55d2f3d (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COUNT(1) as "order_count",
   COALESCE(SUM(base."amount"),0) as "total_amount"
FROM public.d1_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- generated files

-- ==== <hammer>/d1/d1.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.d1_orders')

                          
source: daily_orders is orders -> {
  group_by: order_date
  aggregate:
    order_count is count()
    total_amount is amount.sum()
} extend {
  dimension: is_big is total_amount > 175
  measure: max_total is total_amount.max()
  view: by_size is {
    group_by: is_big
    aggregate: n is count()
    order_by: is_big asc
  }
}

-- ==== <hammer>/d1/d1.malloy.materialize.malloy
##! experimental.persistence
import { daily_orders__mat__base is daily_orders } from 'd1.malloy'

#@ persist name="d1_daily"
source: daily_orders__mat is daily_orders__mat__base
