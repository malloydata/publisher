-- hammer/107-an-unused-join-to-a-supplied-stored-source-does-not-start-a-chain/ujs/ujs.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source counts
-- sourceID: counts@<hammer>/ujs/ujs.malloy
-- connection: orders_pg
-- sourceEntityId: 42610f6ee953ab5bd373c6c2dc3bf8c31983dc10d5faaac92c2ff58c44bea5ac
-- compiler key: add3bd758b374145f2c876a893a6a62fd7612b92707396f89bffcd6a343089c3
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COUNT(1) as "order_count"
FROM public.ujs_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- ==== source daily
-- sourceID: daily@<hammer>/ujs/ujs.malloy
-- connection: orders_pg
-- sourceEntityId: 45f86ecc178f61aa59a4d530e4530194ee0688d1df92036f526e50095dcf79f3
-- compiler key: 6e9338a16903017e0cadcd9b6a07830981604ce9ed265c03e631eb990310418d
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total_amount"
FROM public.ujs_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- ==== source rollup
-- sourceID: rollup@<hammer>/ujs/ujs.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/ujs/ujs.malloy
-- sourceEntityId: 5d450e8d5f7fcdf88ab83bbf60c27d06ebb37899ad36c18a47559a6b3cd2c8ea
-- compiler key: 9508c458098dd2677d0ad4064fe96e9f4d9d6f2166d5a287821d6faf3a1fcb05
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.ujs_orders as base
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

-- ==== <hammer>/ujs/ujs.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.ujs_orders')

                            
source: counts is orders -> {
  group_by: order_date
  aggregate: order_count is count()
}

                           
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}

source: daily_c is daily extend {
  join_one: c is counts on order_date = c.order_date
}

                            
source: rollup is daily_c -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/ujs/ujs.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'ujs.malloy.0.materialize-level.malloy'
import { counts__mat } from 'ujs.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.ujs_orders')

                            
source: counts is counts__mat

                           
source: daily is daily__mat

source: daily_c is daily extend {
  join_one: c is counts on order_date = c.order_date
}

                            
source: rollup is daily_c -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/ujs/ujs.malloy.0.materialize-level.malloy
##! experimental.persistence
import { counts__mat__base is counts } from 'ujs.malloy'
import { daily__mat__base is daily } from 'ujs.malloy'

#@ persist name="ujs_counts"
source: counts__mat is counts__mat__base

#@ persist name="ujs_daily"
source: daily__mat is daily__mat__base

-- ==== <hammer>/ujs/ujs.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'ujs.malloy.0.materialize-build.malloy'

#@ persist name="ujs_rollup"
source: rollup__mat is rollup__mat__base

-- ==== <hammer>/ujs/ujs.malloy.materialize.malloy
##! experimental.persistence
import { counts__mat, daily__mat } from 'ujs.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'ujs.malloy.1.materialize-level.malloy'
