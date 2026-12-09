-- hammer/70-strict-upstream-built-here/sbh/sbh.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/sbh/sbh.malloy
-- connection: orders_pg
-- sourceEntityId: 8ec4a9d96c17409e309e09a640911b2f295a2ee228806c8432879c9360652111
-- compiler key: 8ec4a9d96c17409e309e09a640911b2f295a2ee228806c8432879c9360652111 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.sbh_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/sbh/sbh.malloy
-- connection: orders_pg
-- sourceEntityId: 1b4ed890bea0fb6788f764036b64621f9a8f33da19907642033100598e94e911
-- compiler key: 1b4ed890bea0fb6788f764036b64621f9a8f33da19907642033100598e94e911 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.sbh_orders as base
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

-- ==== <hammer>/sbh/sbh.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.sbh_orders')

                           
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}

                            
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/sbh/sbh.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'sbh.malloy'
import { rollup__mat__base is rollup } from 'sbh.malloy'

#@ persist name="sbh_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

#@ persist name="sbh_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}
