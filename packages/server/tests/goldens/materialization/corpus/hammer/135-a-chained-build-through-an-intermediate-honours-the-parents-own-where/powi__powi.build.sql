-- hammer/135-a-chained-build-through-an-intermediate-honours-the-parents-own-where/powi/powi.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/powi/powi.malloy
-- connection: orders_pg
-- sourceEntityId: 73dcc7b04389ae611b216da9ed07acc1fb841c195aaa021ffc7c825f85ce7fe6
-- compiler key: 73dcc7b04389ae611b216da9ed07acc1fb841c195aaa021ffc7c825f85ce7fe6 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.powi_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base
WHERE base."total_amount">100

-- ==== source rollup_wide
-- sourceID: rollup_wide@<hammer>/powi/powi.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/powi/powi.malloy
-- sourceEntityId: 1413658a3a1b67560ec49e6a6757901759022a1786b9f7e046da63bbcc0a050b
-- compiler key: 1413658a3a1b67560ec49e6a6757901759022a1786b9f7e046da63bbcc0a050b (the sourceEntityId)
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
, __stage2 AS (
  SELECT 
     base."order_date" as "order_date",
     base."total_amount" as "total_amount"
  FROM __stage1 as base
  WHERE base."total_amount">100
)
, __stage3 AS (
  SELECT 
     COALESCE(SUM(base."total_amount"),0) as "grand_total"
  FROM __stage2 as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage3 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     base."total_amount" as "total_amount"
  FROM built.daily as base
  WHERE base."total_amount">100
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

-- ==== <hammer>/powi/powi.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'powi.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.powi_orders')

#(materialize) name="powi_daily"
source: daily is daily__mat extend {
  where: total_amount > 100
}

source: daily_wide is daily -> { select: * }

#(materialize) name="powi_rollup_wide"
source: rollup_wide is daily_wide -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/powi/powi.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'powi.malloy'

#@ persist name="powi_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

-- ==== <hammer>/powi/powi.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup_wide__mat__base is rollup_wide } from 'powi.malloy.0.materialize-build.malloy'

#@ persist name="powi_rollup_wide"
source: rollup_wide__mat is rollup_wide__mat__base -> {
  select:
    grand_total
}

-- ==== <hammer>/powi/powi.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'powi.malloy.0.materialize-level.malloy'
import { rollup_wide__mat } from 'powi.malloy.1.materialize-level.malloy'
