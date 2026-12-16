-- hammer/24-multi-publisher-shared-table/cl/cl.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/cl/cl.malloy
-- connection: orders_pg
-- sourceEntityId: d1da31e645ded4b8cdcb8cce44aa50a866142b4be6aa726b12045d1ec3d226ae
-- compiler key: d1da31e645ded4b8cdcb8cce44aa50a866142b4be6aa726b12045d1ec3d226ae (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.cl_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/cl/cl.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'cl.malloy'

#@ persist name="cl_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}
