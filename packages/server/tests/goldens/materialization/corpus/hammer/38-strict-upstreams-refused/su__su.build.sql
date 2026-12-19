-- hammer/38-strict-upstreams-refused/su/su.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/su/su.malloy
-- connection: orders_pg
-- sourceEntityId: a8a0999131b1180467d956e6ebd259c28e1853a805dee10a244547c93a7cdea5
-- compiler key: a8a0999131b1180467d956e6ebd259c28e1853a805dee10a244547c93a7cdea5 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.su_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/su/su.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/su/su.malloy
-- sourceEntityId: ba12225b94fd8fd3cbc18c7dc5175c46f61a408f4525d3b07372db6bb3ee040e
-- compiler key: ba12225b94fd8fd3cbc18c7dc5175c46f61a408f4525d3b07372db6bb3ee040e (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.su_orders as base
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

-- ==== <hammer>/su/su.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'su.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.su_orders')

#(materialize) name="su_daily"
source: daily is daily__mat

#(materialize) name="su_rollup"
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/su/su.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'su.malloy'

#@ persist name="su_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

-- ==== <hammer>/su/su.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'su.malloy.0.materialize-build.malloy'

#@ persist name="su_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}

-- ==== <hammer>/su/su.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'su.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'su.malloy.1.materialize-level.malloy'
