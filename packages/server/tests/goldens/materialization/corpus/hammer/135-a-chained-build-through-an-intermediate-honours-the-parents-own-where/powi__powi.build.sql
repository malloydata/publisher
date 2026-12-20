-- hammer/135-a-chained-build-through-an-intermediate-honours-the-parents-own-where/powi/powi.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/powi/powi.malloy
-- connection: orders_pg
-- sourceEntityId: 1bf3b74aaf8a23c57f4f6db174d4e95c29accee3abd625936a66628c6f745643
-- compiler key: 72c8e7597aa004c6d27b153ae061c530acd6b3397aad171a8fbf9db0f13e8074
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total_amount"
FROM public.powi_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- ==== source rollup_wide
-- sourceID: rollup_wide@<hammer>/powi/powi.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/powi/powi.malloy
-- sourceEntityId: a668cd56de2a8f66b85b54ec59a7feec4c7d4e5c531317d0b31bc33ed3870abf
-- compiler key: 5080767c07613eb7c9cd94c81a4093ca10a07841e3ba8b2af57456dbd06d7937
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.powi_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."order_date" as "order_date",
     base."total_amount" as "total_amount"
  FROM __stage0 as base
  WHERE base."total_amount">100
)
SELECT 
   COALESCE(SUM(base."total_amount"),0) as "grand_total"
FROM __stage1 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     base."total_amount" as "total_amount"
  FROM built.daily as base
  WHERE base."total_amount">100
)
SELECT 
   COALESCE(SUM(base."total_amount"),0) as "grand_total"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/powi/powi.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.powi_orders')

                            
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
} extend {
  where: total_amount > 100
}

source: daily_wide is daily -> { select: * }

                                  
source: rollup_wide is daily_wide -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/powi/powi.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'powi.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.powi_orders')

                            
source: daily is daily__mat

source: daily_wide is daily -> { select: * }

                                  
source: rollup_wide is daily_wide -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/powi/powi.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'powi.malloy'

#@ persist name="powi_daily"
source: daily__mat is daily__mat__base

-- ==== <hammer>/powi/powi.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup_wide__mat__base is rollup_wide } from 'powi.malloy.0.materialize-build.malloy'

#@ persist name="powi_rollup_wide"
source: rollup_wide__mat is rollup_wide__mat__base

-- ==== <hammer>/powi/powi.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'powi.malloy.0.materialize-level.malloy'
import { rollup_wide__mat } from 'powi.malloy.1.materialize-level.malloy'
