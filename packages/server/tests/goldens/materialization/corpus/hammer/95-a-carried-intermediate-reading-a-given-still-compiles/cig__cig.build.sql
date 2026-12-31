-- hammer/95-a-carried-intermediate-reading-a-given-still-compiles/cig/cig.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/cig/cig.malloy
-- connection: orders_pg
-- sourceEntityId: 98b2d05fbe18392605aa771800c965f5ea7dde1d0cbd4fa6030b3ad81182cd8d
-- compiler key: 649f56cf1567d0516461daa1816296b323649a1d6cc45b87e5847df673d9648b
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
-- reads: daily@<hammer>/cig/cig.malloy
-- sourceEntityId: 0a61686d0ad71ae2b9e2464bf0b24adda66fdc049acd8466f6ac30a93bc94619
-- compiler key: 1d50c82ed2f68ea51021c8dae374bfd8c81ead78a0d8a486b2b28acebf81091b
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
     base."order_date" as "order_date",
     base."region" as "region",
     base."total" as "total"
  FROM __stage1 as base
)
, __stage3 AS (
  SELECT 
     COALESCE(SUM(base."total"),0) as "grand_total"
  FROM __stage2 as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage3 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     base."region" as "region",
     base."total" as "total"
  FROM built.daily as base
)
, __stage1 AS (
  SELECT 
     COALESCE(SUM(base."total"),0) as "grand_total"
  FROM __stage0 as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage1 as base

-- generated files

-- ==== <hammer>/cig/cig.malloy.0.materialize-build.malloy
##! experimental { persistence givens }

import { daily__mat } from 'cig.malloy.0.materialize-level.malloy'
given: REGION :: string

source: orders is orders_pg.table('public.cig_orders')

#(materialize) name="cig_daily"
source: daily is daily__mat

source: daily_wide is daily -> { select: * } extend {
  dimension: is_focus is pick 'yes' when region = $REGION else 'no'
}

#(materialize) name="cig_rollup"
source: rollup is daily_wide -> {
  aggregate: grand_total is total.sum()
}

-- ==== <hammer>/cig/cig.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'cig.malloy'

#@ persist name="cig_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    region,
    total
}

-- ==== <hammer>/cig/cig.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'cig.malloy.0.materialize-build.malloy'

#@ persist name="cig_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}

-- ==== <hammer>/cig/cig.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'cig.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'cig.malloy.1.materialize-level.malloy'
