-- hammer/107-an-unused-join-to-a-supplied-stored-source-does-not-start-a-chain/ujs/ujs.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source counts
-- sourceID: counts@<hammer>/ujs/ujs.malloy
-- connection: orders_pg
-- sourceEntityId: f2ee6d10954c318b614795a53c9d5d3ad58a9ab489026d2b3d8edb0af3034d87
-- compiler key: f2ee6d10954c318b614795a53c9d5d3ad58a9ab489026d2b3d8edb0af3034d87 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COUNT(1) as "order_count"
  FROM public.ujs_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."order_count" as "order_count"
FROM __stage0 as base

-- ==== source daily
-- sourceID: daily@<hammer>/ujs/ujs.malloy
-- connection: orders_pg
-- sourceEntityId: 80f5c3a205651512f1842600b3de7a66ee1078cb997f65b4831c984d73f375fe
-- compiler key: 80f5c3a205651512f1842600b3de7a66ee1078cb997f65b4831c984d73f375fe (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.ujs_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/ujs/ujs.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/ujs/ujs.malloy
-- sourceEntityId: 6e877a00ce09734ebf52a483a34b7f62a7348e6d503ca2e0f06e68cda610fe85
-- compiler key: 6e877a00ce09734ebf52a483a34b7f62a7348e6d503ca2e0f06e68cda610fe85 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.ujs_orders as base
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

-- ==== <hammer>/ujs/ujs.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'ujs.malloy.0.materialize-level.malloy'
import { counts__mat } from 'ujs.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.ujs_orders')

#(materialize) name="ujs_counts"
source: counts is counts__mat

#(materialize) name="ujs_daily"
source: daily is daily__mat

source: daily_c is daily extend {
  join_one: c is counts on order_date = c.order_date
}

#(materialize) name="ujs_rollup"
source: rollup is daily_c -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/ujs/ujs.malloy.0.materialize-level.malloy
##! experimental.persistence
import { counts__mat__base is counts } from 'ujs.malloy'
import { daily__mat__base is daily } from 'ujs.malloy'

#@ persist name="ujs_counts"
source: counts__mat is counts__mat__base -> {
  select:
    order_date,
    order_count
}

#@ persist name="ujs_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

-- ==== <hammer>/ujs/ujs.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'ujs.malloy.0.materialize-build.malloy'

#@ persist name="ujs_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}

-- ==== <hammer>/ujs/ujs.malloy.materialize.malloy
##! experimental.persistence
import { counts__mat, daily__mat } from 'ujs.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'ujs.malloy.1.materialize-level.malloy'
