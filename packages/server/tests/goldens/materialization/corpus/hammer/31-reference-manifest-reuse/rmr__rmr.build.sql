-- hammer/31-reference-manifest-reuse/rmr/rmr.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/rmr/rmr.malloy
-- connection: orders_pg
-- sourceEntityId: 1145757c071b3a9e3bc410664aa6829c9012c09d39bc104e462e0a1ba9319baf
-- compiler key: 1145757c071b3a9e3bc410664aa6829c9012c09d39bc104e462e0a1ba9319baf (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.rmr_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/rmr/rmr.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/rmr/rmr.malloy
-- sourceEntityId: 007153c476192472caa1422e61d7a10bac20bb96e3e5f028a17e58dde3ec7c3d
-- compiler key: 007153c476192472caa1422e61d7a10bac20bb96e3e5f028a17e58dde3ec7c3d (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.rmr_orders as base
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
     COALESCE(SUM(base."total_amount"),0) as "grand_total"
  FROM __stage1 as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage2 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     COALESCE(SUM(base."total_amount"),0) as "grand_total"
  FROM built.daily as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/rmr/rmr.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'rmr.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.rmr_orders')

#(materialize) name="rmr_daily"
source: daily is daily__mat

#(materialize) name="rmr_rollup"
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/rmr/rmr.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'rmr.malloy'

#@ persist name="rmr_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

-- ==== <hammer>/rmr/rmr.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'rmr.malloy.0.materialize-build.malloy'

#@ persist name="rmr_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}

-- ==== <hammer>/rmr/rmr.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'rmr.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'rmr.malloy.1.materialize-level.malloy'
