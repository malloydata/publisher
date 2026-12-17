-- hammer/113-a-same-named-source-in-another-model-is-not-served-from-the-table/shadow/persisted.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/shadow/persisted.malloy
-- connection: orders_pg
-- sourceEntityId: 159525739251daa6d4585183c6928c9a20bbfbeb827bfe3f9d035ce0cce366c2
-- compiler key: 159525739251daa6d4585183c6928c9a20bbfbeb827bfe3f9d035ce0cce366c2 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.shadow_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/shadow/persisted.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'persisted.malloy'

#@ persist name="shadow_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}
