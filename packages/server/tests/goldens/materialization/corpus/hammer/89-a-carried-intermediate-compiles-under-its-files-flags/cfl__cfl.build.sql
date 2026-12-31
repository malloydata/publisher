-- hammer/89-a-carried-intermediate-compiles-under-its-files-flags/cfl/cfl.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/cfl/cfl.malloy
-- connection: orders_pg
-- sourceEntityId: 86d7ac54618efa799236b29be6d2f27d6c5d7a1c2b809aa7b3ad5d74bcbb794b
-- compiler key: 7808db9352ce51694d7a142a4bf233694e526837eb568b108dee18ae7d5f0246
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount",
     COUNT(1) as "order_count"
  FROM public.cfl_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount",
   base."order_count" as "order_count"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/cfl/cfl.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/cfl/cfl.malloy
-- sourceEntityId: ce478480c4fba2380bed9b2ad3dac5f9a41919b5a2ebed85ed65b5a62d835a81
-- compiler key: 0601a0f02c617f24315d711e0fb26810e9bc764d7975fcbb9293d76ac41a2a46
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount",
     COUNT(1) as "order_count"
  FROM public.cfl_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."order_date" as "order_date",
     base."total_amount" as "total_amount",
     base."order_count" as "order_count"
  FROM __stage0 as base
)
, __stage2 AS (
  SELECT 
     base."order_count" as "order_count",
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
     base."order_count" as "order_count",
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

-- ==== <hammer>/cfl/cfl.malloy.0.materialize-build.malloy
##! experimental { persistence, access_modifiers }

import { daily__mat } from 'cfl.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.cfl_orders')

#(materialize) name="cfl_daily"
source: daily is daily__mat

source: daily_public is daily -> { select: * } include {
  public:
    order_date
    total_amount
}

#(materialize) name="cfl_rollup"
source: rollup is daily_public -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/cfl/cfl.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'cfl.malloy'

#@ persist name="cfl_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount,
    order_count
}

-- ==== <hammer>/cfl/cfl.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'cfl.malloy.0.materialize-build.malloy'

#@ persist name="cfl_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}

-- ==== <hammer>/cfl/cfl.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'cfl.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'cfl.malloy.1.materialize-level.malloy'
