-- hammer/31-reference-manifest-reuse/rmr/rmr.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/rmr/rmr.malloy
-- connection: orders_pg
-- sourceEntityId: 1145757c071b3a9e3bc410664aa6829c9012c09d39bc104e462e0a1ba9319baf
-- compiler key: 1145757c071b3a9e3bc410664aa6829c9012c09d39bc104e462e0a1ba9319baf (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.rmr_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/rmr/rmr.malloy
-- connection: orders_pg
-- sourceEntityId: 12348d84c9b02a5585fd9ba1802f02e6c74a8b0142585f667a60a3b4b096cf8b
-- compiler key: 12348d84c9b02a5585fd9ba1802f02e6c74a8b0142585f667a60a3b4b096cf8b (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.rmr_orders as base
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

-- ==== <hammer>/rmr/rmr.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.rmr_orders')

                           
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}

                            
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/rmr/rmr.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'rmr.malloy'
import { rollup__mat__base is rollup } from 'rmr.malloy'

#@ persist name="rmr_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

#@ persist name="rmr_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}
