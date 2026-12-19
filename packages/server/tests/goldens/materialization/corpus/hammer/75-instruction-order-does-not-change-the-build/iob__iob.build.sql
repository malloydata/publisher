-- hammer/75-instruction-order-does-not-change-the-build/iob/iob.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/iob/iob.malloy
-- connection: orders_pg
-- sourceEntityId: f615b3d10c3aee2cd74d42d4da22b11ab788b0a4b03269d904f53aad8fee72c2
-- compiler key: f615b3d10c3aee2cd74d42d4da22b11ab788b0a4b03269d904f53aad8fee72c2 (the sourceEntityId)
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
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/iob/iob.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/iob/iob.malloy
-- sourceEntityId: 9dd6b36745044dca49a17ac5ad50afed974f9b2fbc740384b952f53681de995e
-- compiler key: 9dd6b36745044dca49a17ac5ad50afed974f9b2fbc740384b952f53681de995e (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.iob_orders as base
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

-- ==== <hammer>/iob/iob.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'iob.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.iob_orders')

#(materialize) name="iob_daily"
source: daily is daily__mat

#(materialize) name="iob_rollup"
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/iob/iob.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'iob.malloy'

#@ persist name="iob_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

-- ==== <hammer>/iob/iob.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'iob.malloy.0.materialize-build.malloy'

#@ persist name="iob_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}

-- ==== <hammer>/iob/iob.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'iob.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'iob.malloy.1.materialize-level.malloy'
