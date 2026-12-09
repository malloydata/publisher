-- hammer/103-a-stored-parent-reached-through-a-selective-import-is-stacked-on/sim/orders.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/sim/orders.malloy
-- connection: orders_pg
-- sourceEntityId: 92775dcbcbe6015e0e8c8ee339708c1fc6c9a01034b05c9ec2d04b2bfb34c7cd
-- compiler key: 92775dcbcbe6015e0e8c8ee339708c1fc6c9a01034b05c9ec2d04b2bfb34c7cd (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.sim_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source weekly
-- sourceID: weekly@<hammer>/sim/orders.malloy
-- connection: orders_pg
-- sourceEntityId: c9aa520f5986ab5352ae9829c21c3815d61905cd74c583a55d2924604e5e6d46
-- compiler key: c9aa520f5986ab5352ae9829c21c3815d61905cd74c583a55d2924604e5e6d46 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.sim_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     COALESCE(SUM(base."total_amount"),0) as "grand_total"
  FROM __stage0 as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage1 as base

-- generated files

-- ==== <hammer>/sim/orders.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.sim_orders')

                           
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}

                            
source: weekly is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/sim/orders.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'orders.malloy'
import { weekly__mat__base is weekly } from 'orders.malloy'

#@ persist name="sim_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

#@ persist name="sim_weekly"
source: weekly__mat is weekly__mat__base -> {
  select:
    grand_total
}
