-- hammer/101-a-chained-build-honours-the-parents-own-where/pow/pow.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/pow/pow.malloy
-- connection: orders_pg
-- sourceEntityId: 73f1ce96382b41ee1eee6627cac60da8afd93d41fd7eb8639e91171721c91cf2
-- compiler key: 73f1ce96382b41ee1eee6627cac60da8afd93d41fd7eb8639e91171721c91cf2 (the sourceEntityId)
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
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base
WHERE base."total_amount">100

-- ==== source rollup
-- sourceID: rollup@<hammer>/pow/pow.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/pow/pow.malloy
-- sourceEntityId: 28594a3d3b74a30f28b916becaad3cb67395d2f8a784002d93065ab8e7cbf991
-- compiler key: 28594a3d3b74a30f28b916becaad3cb67395d2f8a784002d93065ab8e7cbf991 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.pow_orders as base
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
, __stage2 AS (
  SELECT 
     COALESCE(SUM(base."total_amount"),0) as "grand_total"
  FROM __stage1 as base
  WHERE base."total_amount">100
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage2 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     COALESCE(SUM(base."total_amount"),0) as "grand_total"
  FROM built.daily as base
  WHERE base."total_amount">100
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/pow/pow.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'pow.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.pow_orders')

#(materialize) name="pow_daily"
source: daily is daily__mat extend {
  where: total_amount > 100
}

#(materialize) name="pow_rollup"
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/pow/pow.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'pow.malloy'

#@ persist name="pow_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

-- ==== <hammer>/pow/pow.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'pow.malloy.0.materialize-build.malloy'

#@ persist name="pow_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}

-- ==== <hammer>/pow/pow.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'pow.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'pow.malloy.1.materialize-level.malloy'
