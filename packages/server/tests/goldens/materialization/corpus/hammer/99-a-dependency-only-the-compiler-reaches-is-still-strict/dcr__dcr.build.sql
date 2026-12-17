-- hammer/99-a-dependency-only-the-compiler-reaches-is-still-strict/dcr/dcr.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source counts
-- sourceID: counts@<hammer>/dcr/dcr.malloy
-- connection: orders_pg
-- sourceEntityId: 9649ac4da618f5bf43b41ba01ae55ea8b1bc4b58c0b17c888f1f64ad1e93bb30
-- compiler key: 9649ac4da618f5bf43b41ba01ae55ea8b1bc4b58c0b17c888f1f64ad1e93bb30 (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COUNT(1) as "order_count"
FROM public.dcr_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- ==== source daily
-- sourceID: daily@<hammer>/dcr/dcr.malloy
-- connection: orders_pg
-- sourceEntityId: 4670d7babf11d94680862c23003c6f6982bdf24affcc6e0a1c8e38be88a7d40a
-- compiler key: 4670d7babf11d94680862c23003c6f6982bdf24affcc6e0a1c8e38be88a7d40a (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total_amount"
FROM public.dcr_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- ==== source rollup
-- sourceID: rollup@<hammer>/dcr/dcr.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/dcr/dcr.malloy, counts@<hammer>/dcr/dcr.malloy
-- sourceEntityId: 7198faaf8672ba01060bb77f1ae48c2820d856f5a172a1d9962efdb8094e749e
-- compiler key: 7198faaf8672ba01060bb77f1ae48c2820d856f5a172a1d9962efdb8094e749e (the sourceEntityId)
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
     COUNT(1) as "order_count"
  FROM public.dcr_orders as base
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

-- ==== <hammer>/dcr/dcr.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.dcr_orders')

                            
source: counts is orders -> {
  group_by: order_date
  aggregate: order_count is count()
}

                           
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
} extend {
  join_one: c is counts on order_date = c.order_date
}

                            
source: rollup is daily -> {
  aggregate:
    grand_total is total_amount.sum()
    orders is c.order_count.sum()
}

-- ==== <hammer>/dcr/dcr.malloy.0.materialize-build.malloy
##! experimental.persistence

import { counts__mat } from 'dcr.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.dcr_orders')

                            
source: counts is counts__mat

                           
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
} extend {
  join_one: c is counts on order_date = c.order_date
}

                            
source: rollup is daily -> {
  aggregate:
    grand_total is total_amount.sum()
    orders is c.order_count.sum()
}

-- ==== <hammer>/dcr/dcr.malloy.0.materialize-level.malloy
##! experimental.persistence
import { counts__mat__base is counts } from 'dcr.malloy'

#@ persist name="dcr_counts"
source: counts__mat is counts__mat__base

-- ==== <hammer>/dcr/dcr.malloy.1.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'dcr.malloy.1.materialize-level.malloy'
import { counts__mat } from 'dcr.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.dcr_orders')

                            
source: counts is counts__mat

                           
source: daily is daily__mat

                            
source: rollup is daily -> {
  aggregate:
    grand_total is total_amount.sum()
    orders is c.order_count.sum()
}

-- ==== <hammer>/dcr/dcr.malloy.1.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'dcr.malloy.0.materialize-build.malloy'

#@ persist name="dcr_daily"
source: daily__mat is daily__mat__base

-- ==== <hammer>/dcr/dcr.malloy.2.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'dcr.malloy.1.materialize-build.malloy'

#@ persist name="dcr_rollup"
source: rollup__mat is rollup__mat__base

-- ==== <hammer>/dcr/dcr.malloy.materialize.malloy
##! experimental.persistence
import { counts__mat } from 'dcr.malloy.0.materialize-level.malloy'
import { daily__mat } from 'dcr.malloy.1.materialize-level.malloy'
import { rollup__mat } from 'dcr.malloy.2.materialize-level.malloy'
