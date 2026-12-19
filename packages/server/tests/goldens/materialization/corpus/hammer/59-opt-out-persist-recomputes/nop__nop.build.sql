-- hammer/59-opt-out-persist-recomputes/nop/nop.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/nop/nop.malloy
-- connection: orders_pg
-- sourceEntityId: 6616e36db29c11af0950cb34934e5563e2f81b8db897ca575ab5513b3b3b95f9
-- compiler key: 6616e36db29c11af0950cb34934e5563e2f81b8db897ca575ab5513b3b3b95f9 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM public.nop_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total" as "total"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/nop/nop.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.nop_orders')

#(materialize) name="nop_daily"
source: daily is orders -> {
  group_by: order_date
  aggregate: total is amount.sum()
}

           
source: daily_optout is daily extend {
  dimension: doubled is total * 2
}

-- ==== <hammer>/nop/nop.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'nop.malloy'

#@ persist name="nop_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total
}
