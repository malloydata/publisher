-- hammer/34-cross-worker-refreshed-manifest/xwr/xwr.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/xwr/xwr.malloy
-- connection: orders_pg
-- sourceEntityId: 85fdca465a8a0859f110830adacbc847d64d633c70c06b7234e1bf73f8b168eb
-- compiler key: 85fdca465a8a0859f110830adacbc847d64d633c70c06b7234e1bf73f8b168eb (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.xwr_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source monthly
-- sourceID: monthly@<hammer>/xwr/xwr.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/xwr/xwr.malloy
-- sourceEntityId: 4ccf1ecacb70232f6f8a2c8959a3dab6ea6bb165cc29a5ddd8969d2c65ba1b81
-- compiler key: 4ccf1ecacb70232f6f8a2c8959a3dab6ea6bb165cc29a5ddd8969d2c65ba1b81 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.xwr_orders as base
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

-- ==== <hammer>/xwr/xwr.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'xwr.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.xwr_orders')

#(materialize) name="xwr_daily"
source: daily is daily__mat

#(materialize) name="xwr_monthly"
source: monthly is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/xwr/xwr.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'xwr.malloy'

#@ persist name="xwr_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

-- ==== <hammer>/xwr/xwr.malloy.1.materialize-level.malloy
##! experimental.persistence
import { monthly__mat__base is monthly } from 'xwr.malloy.0.materialize-build.malloy'

#@ persist name="xwr_monthly"
source: monthly__mat is monthly__mat__base -> {
  select:
    grand_total
}

-- ==== <hammer>/xwr/xwr.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'xwr.malloy.0.materialize-level.malloy'
import { monthly__mat } from 'xwr.malloy.1.materialize-level.malloy'
