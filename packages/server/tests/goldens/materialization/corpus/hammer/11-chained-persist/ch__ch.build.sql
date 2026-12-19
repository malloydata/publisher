-- hammer/11-chained-persist/ch/ch.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/ch/ch.malloy
-- connection: orders_pg
-- sourceEntityId: 275586effd88ade645637e6eed479177b70df88c1334378a16a0bc13fa19a2af
-- compiler key: 275586effd88ade645637e6eed479177b70df88c1334378a16a0bc13fa19a2af (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.ch_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/ch/ch.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/ch/ch.malloy
-- sourceEntityId: 372a7a72e3fbd319ba446215bdcad057099fb10e3ddfed8719753a86fbb17218
-- compiler key: 372a7a72e3fbd319ba446215bdcad057099fb10e3ddfed8719753a86fbb17218 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.ch_orders as base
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

-- ==== <hammer>/ch/ch.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'ch.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.ch_orders')

#(materialize) name="ch_daily"
source: daily is daily__mat

#(materialize) name="ch_rollup"
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/ch/ch.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'ch.malloy'

#@ persist name="ch_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

-- ==== <hammer>/ch/ch.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'ch.malloy.0.materialize-build.malloy'

#@ persist name="ch_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}

-- ==== <hammer>/ch/ch.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'ch.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'ch.malloy.1.materialize-level.malloy'
