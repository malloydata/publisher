-- hammer/75-instruction-order-does-not-change-the-build/iob/iob.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/iob/iob.malloy
-- connection: orders_pg
-- sourceEntityId: 0947240b96050b3c3879f92d154f5258d504001dd378a165db07732fc1744be3
-- compiler key: 0416b96383e1693279bed5c6e6571eb4dc9d61869c7d0d21d4b3de0f37952c3c
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total_amount"
FROM public.iob_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- ==== source rollup
-- sourceID: rollup@<hammer>/iob/iob.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/iob/iob.malloy
-- sourceEntityId: ba0d16f3cc83aae9451ebcea55c807271b4ecf52f1937f630ee1a44e3b2691ff
-- compiler key: f2fb2227eff44a9017d6606a3f354fd44ea476f4aba3bc952a9cf144acaa30cc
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
   COALESCE(SUM(base."total_amount"),0) as "grand_total"
FROM __stage0 as base
-- build SQL with every other planned source built:
SELECT 
   COALESCE(SUM(base."total_amount"),0) as "grand_total"
FROM built.daily as base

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

-- ==== <hammer>/iob/iob.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'iob.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.iob_orders')

                           
source: daily is daily__mat

                            
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/iob/iob.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'iob.malloy'

#@ persist name="iob_daily"
source: daily__mat is daily__mat__base

-- ==== <hammer>/iob/iob.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'iob.malloy.0.materialize-build.malloy'

#@ persist name="iob_rollup"
source: rollup__mat is rollup__mat__base

-- ==== <hammer>/iob/iob.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'iob.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'iob.malloy.1.materialize-level.malloy'
