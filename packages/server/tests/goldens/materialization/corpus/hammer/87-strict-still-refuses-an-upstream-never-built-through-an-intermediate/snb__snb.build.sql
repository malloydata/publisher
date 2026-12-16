-- hammer/87-strict-still-refuses-an-upstream-never-built-through-an-intermediate/snb/snb.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/snb/snb.malloy
-- connection: orders_pg
-- sourceEntityId: 432945af4a72e0facd92c4998840b95f47d3ad1963211977be51bf52921314d5
-- compiler key: 432945af4a72e0facd92c4998840b95f47d3ad1963211977be51bf52921314d5 (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total_amount"
FROM public.snb_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- ==== source rollup
-- sourceID: rollup@<hammer>/snb/snb.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/snb/snb.malloy
-- sourceEntityId: 8f067150c16e8a60bcd4fb8d4db1a38763cdf8254bc941872e56f2a680971e9f
-- compiler key: 8f067150c16e8a60bcd4fb8d4db1a38763cdf8254bc941872e56f2a680971e9f (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.snb_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."order_date" as "order_date",
     base."total_amount" as "total_amount"
  FROM __stage0 as base
)
SELECT 
   COALESCE(SUM(base."total_amount"),0) as "grand_total"
FROM __stage1 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     base."total_amount" as "total_amount"
  FROM built.daily as base
)
SELECT 
   COALESCE(SUM(base."total_amount"),0) as "grand_total"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/snb/snb.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.snb_orders')

                           
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}

source: daily_wide is daily -> { select: * } extend {
  dimension: big_day is total_amount > 100
}

                            
source: rollup is daily_wide -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/snb/snb.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'snb.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.snb_orders')

                           
source: daily is daily__mat

source: daily_wide is daily -> { select: * } extend {
  dimension: big_day is total_amount > 100
}

                            
source: rollup is daily_wide -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/snb/snb.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'snb.malloy'

#@ persist name="snb_daily"
source: daily__mat is daily__mat__base

-- ==== <hammer>/snb/snb.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'snb.malloy.0.materialize-build.malloy'

#@ persist name="snb_rollup"
source: rollup__mat is rollup__mat__base

-- ==== <hammer>/snb/snb.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'snb.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'snb.malloy.1.materialize-level.malloy'
