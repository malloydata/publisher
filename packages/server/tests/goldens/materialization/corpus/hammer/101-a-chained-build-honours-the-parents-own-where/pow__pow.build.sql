-- hammer/101-a-chained-build-honours-the-parents-own-where/pow/pow.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/pow/pow.malloy
-- connection: orders_pg
-- sourceEntityId: 73f1ce96382b41ee1eee6627cac60da8afd93d41fd7eb8639e91171721c91cf2
-- compiler key: 73f1ce96382b41ee1eee6627cac60da8afd93d41fd7eb8639e91171721c91cf2 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.pow_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base
WHERE base."total_amount">100

-- ==== source rollup
-- sourceID: rollup@<hammer>/pow/pow.malloy
-- connection: orders_pg
-- sourceEntityId: b701578f2c900597f97e064fbe0a93bff9c9889cc4b1ce382fe1dd062ea819da
-- compiler key: b701578f2c900597f97e064fbe0a93bff9c9889cc4b1ce382fe1dd062ea819da (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.pow_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     COALESCE(SUM(base."total_amount"),0) as "grand_total"
  FROM __stage0 as base
  WHERE base."total_amount">100
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage1 as base

-- ==== source rollup_wide
-- sourceID: rollup_wide@<hammer>/pow/pow.malloy
-- connection: orders_pg
-- sourceEntityId: 5f879f6204cee2711330e80981a35ea25dc2adfc522d2d4efeca5de515728162
-- compiler key: 5f879f6204cee2711330e80981a35ea25dc2adfc522d2d4efeca5de515728162 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.pow_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."order_date" as "order_date",
     base."total_amount" as "total_amount"
  FROM __stage0 as base
  WHERE base."total_amount">100
)
, __stage2 AS (
  SELECT 
     COALESCE(SUM(base."total_amount"),0) as "grand_total"
  FROM __stage1 as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage2 as base

-- generated files

-- ==== <hammer>/pow/pow.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.pow_orders')

                           
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
} extend {
  where: total_amount > 100
}

source: daily_wide is daily -> { select: * }

                            
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}

                                 
source: rollup_wide is daily_wide -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/pow/pow.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'pow.malloy'
import { rollup__mat__base is rollup } from 'pow.malloy'
import { rollup_wide__mat__base is rollup_wide } from 'pow.malloy'

#@ persist name="pow_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

#@ persist name="pow_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}

#@ persist name="pow_rollup_wide"
source: rollup_wide__mat is rollup_wide__mat__base -> {
  select:
    grand_total
}
