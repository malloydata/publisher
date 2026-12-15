-- hammer/59-opt-out-persist-recomputes/nop/nop.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/nop/nop.malloy
-- connection: orders_pg
-- sourceEntityId: 702384af7c548f120a4fa7c280e7c82cd05b7ac2d1cf70e98a44b9dc0904452c
-- compiler key: 702384af7c548f120a4fa7c280e7c82cd05b7ac2d1cf70e98a44b9dc0904452c (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total"
FROM public.nop_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- generated files

-- ==== <hammer>/nop/nop.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.nop_orders')

                           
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
source: daily__mat is daily__mat__base
