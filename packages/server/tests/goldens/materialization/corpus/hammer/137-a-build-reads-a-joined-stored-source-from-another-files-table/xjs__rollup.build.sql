-- hammer/137-a-build-reads-a-joined-stored-source-from-another-files-table/xjs/rollup.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source counts
-- sourceID: counts@<hammer>/xjs/counts.malloy
-- connection: orders_pg
-- sourceEntityId: f7b1a760f9487d43ff93dd97f149d7a86638fe576a4b7a75b877eb164c3041c8
-- compiler key: f7b1a760f9487d43ff93dd97f149d7a86638fe576a4b7a75b877eb164c3041c8 (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COUNT(1) as "order_count"
FROM public.xjs_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- ==== source daily
-- sourceID: daily@<hammer>/xjs/daily.malloy
-- connection: orders_pg
-- sourceEntityId: 1dc9813a79b435e90b363ee6f0e6657119d123aa9ab780cd9125c1f93c98a927
-- compiler key: 1dc9813a79b435e90b363ee6f0e6657119d123aa9ab780cd9125c1f93c98a927 (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total_amount"
FROM public.xjs_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- ==== source rollup
-- sourceID: rollup@<hammer>/xjs/rollup.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/xjs/daily.malloy, counts@<hammer>/xjs/counts.malloy
-- sourceEntityId: 0fb5f1ebc1fa4d793fa0eb75166f6350561a3130dc6fbfcd8482ca7b30e7acdf
-- compiler key: 0fb5f1ebc1fa4d793fa0eb75166f6350561a3130dc6fbfcd8482ca7b30e7acdf (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.xjs_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."order_date" as "order_date",
     COUNT(1) as "order_count"
  FROM public.xjs_orders as base
  GROUP BY 1
)
SELECT 
   COALESCE(SUM(base."total_amount"),0) as "grand_total",
   COALESCE((
        SELECT SUM(a.val) as value
        FROM (
          SELECT UNNEST(list(distinct {key:c_0."order_date", val: CASE WHEN c_0."order_date" IS NOT NULL THEN c_0."order_count" END})) a
        )
      ),0) as "orders"
FROM __stage0 as base
 LEFT JOIN __stage1 AS c_0
  ON base."order_date"=c_0."order_date"
-- build SQL with every other planned source built:
SELECT 
   COALESCE(SUM(base."total_amount"),0) as "grand_total",
   COALESCE((
        SELECT SUM(a.val) as value
        FROM (
          SELECT UNNEST(list(distinct {key:c_0."order_date", val: CASE WHEN c_0."order_date" IS NOT NULL THEN c_0."order_count" END})) a
        )
      ),0) as "orders"
FROM built.daily as base
 LEFT JOIN built.counts AS c_0
  ON base."order_date"=c_0."order_date"

-- generated files

-- ==== <hammer>/xjs/counts.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.xjs_orders')

                            
source: counts is orders -> {
  group_by: order_date
  aggregate: order_count is count()
}

-- ==== <hammer>/xjs/counts.malloy.daily.malloy.0.materialize-chain.malloy
##! experimental.persistence

import { counts__mat } from './counts.malloy.materialize.malloy'
source: orders is orders_pg.table('public.xjs_orders')

                            
source: counts is counts__mat

-- ==== <hammer>/xjs/counts.malloy.materialize.malloy
##! experimental.persistence
import { counts__mat__base is counts } from 'counts.malloy'

#@ persist name="xjs_counts"
source: counts__mat is counts__mat__base

-- ==== <hammer>/xjs/daily.malloy
##! experimental.persistence
import "counts.malloy"

                           
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
} extend {
  join_one: c is counts on order_date = c.order_date
}

-- ==== <hammer>/xjs/daily.malloy.0.materialize-build.malloy
##! experimental.persistence
import './counts.malloy.daily.malloy.0.materialize-chain.malloy'

                           
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
} extend {
  join_one: c is counts on order_date = c.order_date
}

-- ==== <hammer>/xjs/daily.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'daily.malloy.0.materialize-build.malloy'

#@ persist name="xjs_daily"
source: daily__mat is daily__mat__base

-- ==== <hammer>/xjs/daily.malloy.rollup.malloy.0.materialize-chain.malloy
##! experimental.persistence
import { daily__mat } from './daily.malloy.materialize.malloy'
import "counts.malloy"

                           
source: daily is daily__mat

-- ==== <hammer>/xjs/rollup.malloy
##! experimental.persistence
import "daily.malloy"

                            
source: rollup is daily -> {
  aggregate:
    grand_total is total_amount.sum()
    orders is c.order_count.sum()
}

-- ==== <hammer>/xjs/rollup.malloy.0.materialize-build.malloy
##! experimental.persistence
import './daily.malloy.rollup.malloy.0.materialize-chain.malloy'

                            
source: rollup is daily -> {
  aggregate:
    grand_total is total_amount.sum()
    orders is c.order_count.sum()
}

-- ==== <hammer>/xjs/rollup.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'daily.malloy.materialize.malloy'
import { rollup__mat__base is rollup } from 'rollup.malloy.0.materialize-build.malloy'

#@ persist name="xjs_rollup"
source: rollup__mat is rollup__mat__base
