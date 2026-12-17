-- hammer/43-authorize-refused/az/az.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/az/az.malloy
-- connection: orders_pg
-- sourceEntityId: d24a1083213eacd69fbf83c57029a874fd551dc5007847bbfbf5248880e05bc7
-- compiler key: d24a1083213eacd69fbf83c57029a874fd551dc5007847bbfbf5248880e05bc7 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.az_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/az/az.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'az.malloy'

#@ persist name="az_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}
