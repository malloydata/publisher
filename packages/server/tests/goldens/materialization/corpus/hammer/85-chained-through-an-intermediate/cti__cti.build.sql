-- hammer/85-chained-through-an-intermediate/cti/cti.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/cti/cti.malloy
-- connection: orders_pg
-- sourceEntityId: a3a24615732972e054c0574c7ed8dff41fdc9bca05d5552c04bf8c787c9711e9
-- compiler key: a3a24615732972e054c0574c7ed8dff41fdc9bca05d5552c04bf8c787c9711e9 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.cti_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/cti/cti.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/cti/cti.malloy
-- sourceEntityId: 08e4852aa950c8ef0d77f81756ac7a7cf610934daa8874a9974314e66d418c3a
-- compiler key: 08e4852aa950c8ef0d77f81756ac7a7cf610934daa8874a9974314e66d418c3a (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.cti_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."order_date" as "order_date",
     base."total_amount" as "total_amount"
  FROM __stage0 as base
)
, __stage2 AS (
  SELECT 
     base."order_date" as "order_date",
     base."total_amount" as "total_amount"
  FROM __stage1 as base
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

-- ==== <hammer>/cti/cti.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'cti.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.cti_orders')

#(materialize) name="cti_daily"
source: daily is daily__mat

source: daily_wide is daily -> { select: * } extend {
  dimension: big_day is total_amount > 100
}

#(materialize) name="cti_rollup"
source: rollup is daily_wide -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/cti/cti.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'cti.malloy'

#@ persist name="cti_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

-- ==== <hammer>/cti/cti.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'cti.malloy.0.materialize-build.malloy'

#@ persist name="cti_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}

-- ==== <hammer>/cti/cti.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'cti.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'cti.malloy.1.materialize-level.malloy'
