-- hammer/34-cross-worker-refreshed-manifest/xwr/xwr.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/xwr/xwr.malloy
-- connection: orders_pg
-- sourceEntityId: 85fdca465a8a0859f110830adacbc847d64d633c70c06b7234e1bf73f8b168eb
-- compiler key: 85fdca465a8a0859f110830adacbc847d64d633c70c06b7234e1bf73f8b168eb (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.xwr_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source monthly
-- sourceID: monthly@<hammer>/xwr/xwr.malloy
-- connection: orders_pg
-- sourceEntityId: 26264390ddef3562c9ef16a2fd1125c2f475da822fd97ef0260d89752ad55b8f
-- compiler key: 26264390ddef3562c9ef16a2fd1125c2f475da822fd97ef0260d89752ad55b8f (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.xwr_orders as base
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

-- ==== <hammer>/xwr/xwr.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.xwr_orders')

                           
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}

                             
source: monthly is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/xwr/xwr.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'xwr.malloy'
import { monthly__mat__base is monthly } from 'xwr.malloy'

#@ persist name="xwr_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

#@ persist name="xwr_monthly"
source: monthly__mat is monthly__mat__base -> {
  select:
    grand_total
}
