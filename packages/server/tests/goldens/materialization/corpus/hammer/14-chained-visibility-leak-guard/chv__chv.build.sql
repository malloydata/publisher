-- hammer/14-chained-visibility-leak-guard/chv/chv.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/chv/chv.malloy
-- connection: orders_pg
-- sourceEntityId: c769d21dc9ce4fad6adb1e55b632d9b4cc0825ff305631d1d657f7a955f8ac84
-- compiler key: c769d21dc9ce4fad6adb1e55b632d9b4cc0825ff305631d1d657f7a955f8ac84 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     base."region" as "region",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.chv_orders as base
  GROUP BY 1,2
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."region" as "region",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/chv/chv.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/chv/chv.malloy
-- sourceEntityId: e18cdeecda0a3e2f47962e6596bdf49bd0a7afe43068e99950811c16f64625dc
-- compiler key: e18cdeecda0a3e2f47962e6596bdf49bd0a7afe43068e99950811c16f64625dc (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     base."region" as "region",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.chv_orders as base
  GROUP BY 1,2
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."order_date" as "order_date",
     base."region" as "region",
     base."total_amount" as "total_amount"
  FROM __stage0 as base
)
, __stage2 AS (
  SELECT 
     base."order_date" as "order_date",
     base."region" as "region",
     COALESCE(SUM(base."total_amount"),0) as "t"
  FROM __stage1 as base
  GROUP BY 1,2
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."t" as "t"
FROM __stage2 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     base."region" as "region",
     COALESCE(SUM(base."total_amount"),0) as "t"
  FROM built.daily as base
  GROUP BY 1,2
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."t" as "t"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/chv/chv.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'chv.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.chv_orders')

#(materialize) name="chv_daily"
source: daily is daily__mat

#(materialize) name="chv_rollup"
source: rollup is daily -> {
  group_by: order_date, region
  aggregate: t is total_amount.sum()
} extend {
  except: region
}

-- ==== <hammer>/chv/chv.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'chv.malloy'

#@ persist name="chv_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    region,
    total_amount
}

-- ==== <hammer>/chv/chv.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'chv.malloy.0.materialize-build.malloy'

#@ persist name="chv_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    order_date,
    t
}

-- ==== <hammer>/chv/chv.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'chv.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'chv.malloy.1.materialize-level.malloy'
