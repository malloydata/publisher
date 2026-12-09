-- hammer/14-chained-visibility-leak-guard/chv/chv.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/chv/chv.malloy
-- connection: orders_pg
-- sourceEntityId: c769d21dc9ce4fad6adb1e55b632d9b4cc0825ff305631d1d657f7a955f8ac84
-- compiler key: c769d21dc9ce4fad6adb1e55b632d9b4cc0825ff305631d1d657f7a955f8ac84 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     base."region" as "region",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.chv_orders as base
  GROUP BY 1,2
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."region" as "region",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/chv/chv.malloy
-- connection: orders_pg
-- sourceEntityId: 822055b4ffed81a7790f96838a260ebecad676e1e5a0dfdedfa8b1d26f4e9170
-- compiler key: 822055b4ffed81a7790f96838a260ebecad676e1e5a0dfdedfa8b1d26f4e9170 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     base."region" as "region",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.chv_orders as base
  GROUP BY 1,2
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."order_date" as "order_date",
     base."region" as "region",
     COALESCE(SUM(base."total_amount"),0) as "t"
  FROM __stage0 as base
  GROUP BY 1,2
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."t" as "t"
FROM __stage1 as base

-- generated files

-- ==== <hammer>/chv/chv.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.chv_orders')

                           
source: daily is orders -> {
  group_by: order_date, region
  aggregate: total_amount is amount.sum()
}

                            
source: rollup is daily -> {
  group_by: order_date, region
  aggregate: t is total_amount.sum()
} extend {
  except: region
}

-- ==== <hammer>/chv/chv.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'chv.malloy'
import { rollup__mat__base is rollup } from 'chv.malloy'

#@ persist name="chv_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    region,
    total_amount
}

#@ persist name="chv_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    order_date,
    t
}
