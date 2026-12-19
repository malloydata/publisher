-- hammer/70-strict-upstream-built-here/sbh/sbh.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/sbh/sbh.malloy
-- connection: orders_pg
-- sourceEntityId: 8ec4a9d96c17409e309e09a640911b2f295a2ee228806c8432879c9360652111
-- compiler key: 8ec4a9d96c17409e309e09a640911b2f295a2ee228806c8432879c9360652111 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.sbh_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/sbh/sbh.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/sbh/sbh.malloy
-- sourceEntityId: 7b9aee9e07acdb0fc3fdea242ef619e69da555e9c2100301094643519dce8e24
-- compiler key: 7b9aee9e07acdb0fc3fdea242ef619e69da555e9c2100301094643519dce8e24 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.sbh_orders as base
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

-- ==== <hammer>/sbh/sbh.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'sbh.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.sbh_orders')

#(materialize) name="sbh_daily"
source: daily is daily__mat

#(materialize) name="sbh_rollup"
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/sbh/sbh.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'sbh.malloy'

#@ persist name="sbh_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

-- ==== <hammer>/sbh/sbh.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'sbh.malloy.0.materialize-build.malloy'

#@ persist name="sbh_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}

-- ==== <hammer>/sbh/sbh.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'sbh.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'sbh.malloy.1.materialize-level.malloy'
