-- hammer/95-a-carried-intermediate-reading-a-given-still-compiles/cig/cig.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/cig/cig.malloy
-- connection: orders_pg
-- sourceEntityId: 649f56cf1567d0516461daa1816296b323649a1d6cc45b87e5847df673d9648b
-- compiler key: 649f56cf1567d0516461daa1816296b323649a1d6cc45b87e5847df673d9648b (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     base."region" as "region",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM public.cig_orders as base
  GROUP BY 1,2
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."region" as "region",
   base."total" as "total"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/cig/cig.malloy
-- connection: orders_pg
-- sourceEntityId: 36763b8fe51d2adc22266d7cd0405558172aa15837a218360b6ed4d4240248cf
-- compiler key: 36763b8fe51d2adc22266d7cd0405558172aa15837a218360b6ed4d4240248cf (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     base."region" as "region",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM public.cig_orders as base
  GROUP BY 1,2
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."order_date" as "order_date",
     base."region" as "region",
     base."total" as "total"
  FROM __stage0 as base
)
, __stage2 AS (
  SELECT 
     COALESCE(SUM(base."total"),0) as "grand_total"
  FROM __stage1 as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage2 as base

-- generated files

-- ==== <hammer>/cig/cig.malloy
##! experimental { persistence givens }

given: REGION :: string

source: orders is orders_pg.table('public.cig_orders')

                           
source: daily is orders -> {
  group_by: order_date, region
  aggregate: total is amount.sum()
}

source: daily_wide is daily -> { select: * } extend {
  dimension: is_focus is pick 'yes' when region = $REGION else 'no'
}

                            
source: rollup is daily_wide -> {
  aggregate: grand_total is total.sum()
}

-- ==== <hammer>/cig/cig.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'cig.malloy'
import { rollup__mat__base is rollup } from 'cig.malloy'

#@ persist name="cig_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    region,
    total
}

#@ persist name="cig_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}
