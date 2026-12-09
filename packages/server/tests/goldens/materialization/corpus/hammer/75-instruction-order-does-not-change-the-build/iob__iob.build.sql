-- hammer/75-instruction-order-does-not-change-the-build/iob/iob.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/iob/iob.malloy
-- connection: orders_pg
-- sourceEntityId: f615b3d10c3aee2cd74d42d4da22b11ab788b0a4b03269d904f53aad8fee72c2
-- compiler key: f615b3d10c3aee2cd74d42d4da22b11ab788b0a4b03269d904f53aad8fee72c2 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.iob_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/iob/iob.malloy
-- connection: orders_pg
-- sourceEntityId: ec6e82fc9f2880409506a2096b22b7e021aaf87ff8ff688cc963d24057ed17f9
-- compiler key: ec6e82fc9f2880409506a2096b22b7e021aaf87ff8ff688cc963d24057ed17f9 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.iob_orders as base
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

-- ==== <hammer>/iob/iob.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.iob_orders')

                           
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}

                            
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/iob/iob.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'iob.malloy'
import { rollup__mat__base is rollup } from 'iob.malloy'

#@ persist name="iob_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

#@ persist name="iob_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}
