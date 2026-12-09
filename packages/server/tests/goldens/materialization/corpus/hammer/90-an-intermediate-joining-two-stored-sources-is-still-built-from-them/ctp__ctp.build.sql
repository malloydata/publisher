-- hammer/90-an-intermediate-joining-two-stored-sources-is-still-built-from-them/ctp/ctp.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/ctp/ctp.malloy
-- connection: orders_pg
-- sourceEntityId: 130b04c93abc4fbcd45ace2bf0bff5e8ce4f3ba785a985b073126cf289c741fb
-- compiler key: 130b04c93abc4fbcd45ace2bf0bff5e8ce4f3ba785a985b073126cf289c741fb (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.ctp_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source daily_counts
-- sourceID: daily_counts@<hammer>/ctp/ctp.malloy
-- connection: orders_pg
-- sourceEntityId: 7e1ccec0acab26919b2ef3911a1d87dabdcf6cd24830f2c73a9f5c1962ea9db0
-- compiler key: 7e1ccec0acab26919b2ef3911a1d87dabdcf6cd24830f2c73a9f5c1962ea9db0 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COUNT(1) as "order_count"
  FROM public.ctp_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."order_count" as "order_count"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/ctp/ctp.malloy
-- connection: orders_pg
-- sourceEntityId: da301739c09312f9cf3e1b0d12c3c91fdf5d3e1b30cb03e5622727387c99821b
-- compiler key: da301739c09312f9cf3e1b0d12c3c91fdf5d3e1b30cb03e5622727387c99821b (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.ctp_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."order_date" as "order_date",
     COUNT(1) as "order_count"
  FROM public.ctp_orders as base
  GROUP BY 1
)
, __stage2 AS (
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
)
SELECT 
   base."grand_total" as "grand_total",
   base."orders" as "orders"
FROM __stage2 as base

-- generated files

-- ==== <hammer>/ctp/ctp.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.ctp_orders')

                           
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}

                                  
source: daily_counts is orders -> {
  group_by: order_date
  aggregate: order_count is count()
}

source: joined is daily extend {
  join_one: c is daily_counts on order_date = c.order_date
}

                            
source: rollup is joined -> {
  aggregate:
    grand_total is total_amount.sum()
    orders is c.order_count.sum()
}

-- ==== <hammer>/ctp/ctp.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'ctp.malloy'
import { daily_counts__mat__base is daily_counts } from 'ctp.malloy'
import { rollup__mat__base is rollup } from 'ctp.malloy'

#@ persist name="ctp_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

#@ persist name="ctp_daily_counts"
source: daily_counts__mat is daily_counts__mat__base -> {
  select:
    order_date,
    order_count
}

#@ persist name="ctp_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total,
    orders
}
