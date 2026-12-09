-- hammer/38-strict-upstreams-refused/su/su.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/su/su.malloy
-- connection: orders_pg
-- sourceEntityId: a8a0999131b1180467d956e6ebd259c28e1853a805dee10a244547c93a7cdea5
-- compiler key: a8a0999131b1180467d956e6ebd259c28e1853a805dee10a244547c93a7cdea5 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.su_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/su/su.malloy
-- connection: orders_pg
-- sourceEntityId: 70cae485de633341a8f0990b1c03c016afc1f496c86b7ed17fca4da9530638da
-- compiler key: 70cae485de633341a8f0990b1c03c016afc1f496c86b7ed17fca4da9530638da (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.su_orders as base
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

-- ==== <hammer>/su/su.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.su_orders')

                          
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}

                           
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/su/su.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'su.malloy'
import { rollup__mat__base is rollup } from 'su.malloy'

#@ persist name="su_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

#@ persist name="su_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}
