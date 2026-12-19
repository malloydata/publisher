-- hammer/103-a-stored-parent-reached-through-a-selective-import-is-stacked-on/sim/orders.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/sim/orders.malloy
-- connection: orders_pg
-- sourceEntityId: 92775dcbcbe6015e0e8c8ee339708c1fc6c9a01034b05c9ec2d04b2bfb34c7cd
-- compiler key: 92775dcbcbe6015e0e8c8ee339708c1fc6c9a01034b05c9ec2d04b2bfb34c7cd (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.sim_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source weekly
-- sourceID: weekly@<hammer>/sim/orders.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/sim/orders.malloy
-- sourceEntityId: 25516bdbea6d7988d9cc584ee4ed32f51687f5a3002de00a598bc2a34759e909
-- compiler key: 25516bdbea6d7988d9cc584ee4ed32f51687f5a3002de00a598bc2a34759e909 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.sim_orders as base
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

-- ==== <hammer>/sim/orders.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'orders.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.sim_orders')

#(materialize) name="sim_daily"
source: daily is daily__mat

#(materialize) name="sim_weekly"
source: weekly is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/sim/orders.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'orders.malloy'

#@ persist name="sim_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

-- ==== <hammer>/sim/orders.malloy.1.materialize-level.malloy
##! experimental.persistence
import { weekly__mat__base is weekly } from 'orders.malloy.0.materialize-build.malloy'

#@ persist name="sim_weekly"
source: weekly__mat is weekly__mat__base -> {
  select:
    grand_total
}

-- ==== <hammer>/sim/orders.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'orders.malloy.0.materialize-level.malloy'
import { weekly__mat } from 'orders.malloy.1.materialize-level.malloy'
