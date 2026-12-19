-- hammer/99-a-dependency-only-the-compiler-reaches-is-still-strict/dcr/dcr.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source counts
-- sourceID: counts@<hammer>/dcr/dcr.malloy
-- connection: orders_pg
-- sourceEntityId: 7c11a282086efacaca49b0a6ce26cbe48bc25fa22c9286049f00ecc278b3f632
-- compiler key: 7c11a282086efacaca49b0a6ce26cbe48bc25fa22c9286049f00ecc278b3f632 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COUNT(1) as "order_count"
  FROM public.dcr_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."order_count" as "order_count"
FROM __stage0 as base

-- ==== source daily
-- sourceID: daily@<hammer>/dcr/dcr.malloy
-- connection: orders_pg
-- sourceEntityId: 343d6c24975e7f9939fde9dce0d16a5e7958c2e8b5b97904d4d16f6ed6f221e4
-- compiler key: 343d6c24975e7f9939fde9dce0d16a5e7958c2e8b5b97904d4d16f6ed6f221e4 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.dcr_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/dcr/dcr.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/dcr/dcr.malloy, counts@<hammer>/dcr/dcr.malloy
-- sourceEntityId: 28e28a0ee892c446d94138445c94101840b05362234fa3e116dc4d885a4d8464
-- compiler key: 28e28a0ee892c446d94138445c94101840b05362234fa3e116dc4d885a4d8464 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.dcr_orders as base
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
  FROM public.dcr_orders as base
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
   LEFT JOIN (SELECT GEN_RANDOM_UUID() as "__distinct_key", x.*  FROM built.counts as x) AS c_0
    ON base."order_date"=c_0."order_date"
)
SELECT 
   base."grand_total" as "grand_total",
   base."orders" as "orders"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/dcr/dcr.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'dcr.malloy.0.materialize-level.malloy'
import { counts__mat } from 'dcr.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.dcr_orders')

#(materialize) name="dcr_counts"
source: counts is counts__mat

#(materialize) name="dcr_daily"
source: daily is daily__mat extend {
  join_one: c is counts on order_date = c.order_date
}

#(materialize) name="dcr_rollup"
source: rollup is daily -> {
  aggregate:
    grand_total is total_amount.sum()
    orders is c.order_count.sum()
}

-- ==== <hammer>/dcr/dcr.malloy.0.materialize-level.malloy
##! experimental.persistence
import { counts__mat__base is counts } from 'dcr.malloy'
import { daily__mat__base is daily } from 'dcr.malloy'

#@ persist name="dcr_counts"
source: counts__mat is counts__mat__base -> {
  select:
    order_date,
    order_count
}

#@ persist name="dcr_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

-- ==== <hammer>/dcr/dcr.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'dcr.malloy.0.materialize-build.malloy'

#@ persist name="dcr_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total,
    orders
}

-- ==== <hammer>/dcr/dcr.malloy.materialize.malloy
##! experimental.persistence
import { counts__mat, daily__mat } from 'dcr.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'dcr.malloy.1.materialize-level.malloy'
