-- hammer/87-strict-still-refuses-an-upstream-never-built-through-an-intermediate/snb/snb.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/snb/snb.malloy
-- connection: orders_pg
-- sourceEntityId: d504decc0681a1877302407d36b58a0c72cde4b6c1e5a00ed91a66080a5ed3fe
-- compiler key: d504decc0681a1877302407d36b58a0c72cde4b6c1e5a00ed91a66080a5ed3fe (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.snb_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/snb/snb.malloy
-- connection: orders_pg
-- sourceEntityId: bab0d15dcbf302f23076d95b9aa37b1dce7b24dcd1713bf1f59233e661e112a2
-- compiler key: bab0d15dcbf302f23076d95b9aa37b1dce7b24dcd1713bf1f59233e661e112a2 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.snb_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."order_date" as "order_date",
     base."total_amount" as "total_amount"
  FROM __stage0 as base
)
, __stage2 AS (
  SELECT 
     COALESCE(SUM(base."total_amount"),0) as "grand_total"
  FROM __stage1 as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage2 as base

-- generated files

-- ==== <hammer>/snb/snb.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.snb_orders')

                           
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}

source: daily_wide is daily -> { select: * } extend {
  dimension: big_day is total_amount > 100
}

                            
source: rollup is daily_wide -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/snb/snb.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'snb.malloy'
import { rollup__mat__base is rollup } from 'snb.malloy'

#@ persist name="snb_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

#@ persist name="snb_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}
