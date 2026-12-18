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
-- reads: daily@<hammer>/ctp/ctp.malloy, daily_counts@<hammer>/ctp/ctp.malloy
-- sourceEntityId: e0e6acc127c590c23518cbf1821f71e1b32c6917bc58e236d3177382111de7fd
-- compiler key: e0e6acc127c590c23518cbf1821f71e1b32c6917bc58e236d3177382111de7fd (the sourceEntityId)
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
     base."total_amount" as "total_amount"
  FROM __stage0 as base
)
, __stage2 AS (
  SELECT 
     base."order_date" as "order_date",
     COUNT(1) as "order_count"
  FROM public.ctp_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage3 AS (
  SELECT 
     base."order_date" as "order_date",
     base."order_count" as "order_count"
  FROM __stage2 as base
)
, __stage4 AS (
  SELECT 
     COALESCE(SUM(base."total_amount"),0) as "grand_total",
     COALESCE((
          SELECT SUM(a.val) as value
          FROM (
            SELECT UNNEST(list(distinct {key:c_0."__distinct_key", val: CASE WHEN c_0."__distinct_key" IS NOT NULL THEN c_0."order_count" END})) a
          )
        ),0) as "orders"
  FROM __stage1 as base
   LEFT JOIN (SELECT GEN_RANDOM_UUID() as "__distinct_key", x.*  FROM __stage3 as x) AS c_0
    ON base."order_date"=c_0."order_date"
)
SELECT 
   base."grand_total" as "grand_total",
   base."orders" as "orders"
FROM __stage4 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     COALESCE(SUM(base."total_amount"),0) as "grand_total",
     COALESCE((
          SELECT SUM(a.val) as value
          FROM (
            SELECT UNNEST(list(distinct {key:c_0."__distinct_key", val: CASE WHEN c_0."__distinct_key" IS NOT NULL THEN c_0."order_count" END})) a
          )
        ),0) as "orders"
  FROM built.daily as base
   LEFT JOIN (SELECT GEN_RANDOM_UUID() as "__distinct_key", x.*  FROM built.daily_counts as x) AS c_0
    ON base."order_date"=c_0."order_date"
)
SELECT 
   base."grand_total" as "grand_total",
   base."orders" as "orders"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/ctp/ctp.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'ctp.malloy.0.materialize-level.malloy'
import { daily_counts__mat } from 'ctp.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.ctp_orders')

#(materialize) name="ctp_daily"
source: daily is daily__mat

#(materialize) name="ctp_daily_counts"
source: daily_counts is daily_counts__mat

source: joined is daily extend {
  join_one: c is daily_counts on order_date = c.order_date
}

#(materialize) name="ctp_rollup"
source: rollup is joined -> {
  aggregate:
    grand_total is total_amount.sum()
    orders is c.order_count.sum()
}

-- ==== <hammer>/ctp/ctp.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'ctp.malloy'
import { daily_counts__mat__base is daily_counts } from 'ctp.malloy'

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

-- ==== <hammer>/ctp/ctp.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'ctp.malloy.0.materialize-build.malloy'

#@ persist name="ctp_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total,
    orders
}

-- ==== <hammer>/ctp/ctp.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat, daily_counts__mat } from 'ctp.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'ctp.malloy.1.materialize-level.malloy'
