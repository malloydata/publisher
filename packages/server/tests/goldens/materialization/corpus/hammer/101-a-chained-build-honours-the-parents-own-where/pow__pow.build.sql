-- hammer/101-a-chained-build-honours-the-parents-own-where/pow/pow.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/pow/pow.malloy
-- connection: orders_pg
-- sourceEntityId: da948460b5d6502931ca9f86fd869d810bbdf141b4a9533d3255071595e54840
-- compiler key: da948460b5d6502931ca9f86fd869d810bbdf141b4a9533d3255071595e54840 (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total_amount"
FROM public.pow_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- ==== source rollup
-- sourceID: rollup@<hammer>/pow/pow.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/pow/pow.malloy
-- sourceEntityId: ac73059f2d2e96c361028db929c2655c05cee2fb50faac3574446180a1367142
-- compiler key: ac73059f2d2e96c361028db929c2655c05cee2fb50faac3574446180a1367142 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.pow_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   COALESCE(SUM(base."total_amount"),0) as "grand_total"
FROM __stage0 as base
WHERE base."total_amount">100
-- build SQL with every other planned source built:
SELECT 
   COALESCE(SUM(base."total_amount"),0) as "grand_total"
FROM built.daily as base
WHERE base."total_amount">100

-- generated files

-- ==== <hammer>/pow/pow.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.pow_orders')

                           
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
} extend {
  where: total_amount > 100
}

                            
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/pow/pow.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'pow.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.pow_orders')

                           
source: daily is daily__mat

                            
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/pow/pow.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'pow.malloy'

#@ persist name="pow_daily"
source: daily__mat is daily__mat__base

-- ==== <hammer>/pow/pow.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'pow.malloy.0.materialize-build.malloy'

#@ persist name="pow_rollup"
source: rollup__mat is rollup__mat__base

-- ==== <hammer>/pow/pow.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'pow.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'pow.malloy.1.materialize-level.malloy'
