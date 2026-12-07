-- hammer/01-flat-source/d0/d0.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily_orders
-- sourceID: daily_orders@<hammer>/d0/d0.malloy
-- connection: orders_pg
-- sourceEntityId: acdaa52084bb84971a098ea4ed695f8f69388f9bdaeacde4ede66cb96acb7e84
-- compiler key: acdaa52084bb84971a098ea4ed695f8f69388f9bdaeacde4ede66cb96acb7e84 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COUNT(1) as "order_count",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."order_count" as "order_count",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/d0/d0.malloy.materialize.malloy
##! experimental.persistence
import { daily_orders__mat__base is daily_orders } from 'd0.malloy'

#@ persist name="d0_daily"
source: daily_orders__mat is daily_orders__mat__base -> {
  select:
    order_date,
    order_count,
    total_amount
}
