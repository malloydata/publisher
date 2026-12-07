-- hammer/17-cross-model-dag/xm/agg.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/xm/agg.malloy
-- connection: orders_pg
-- sourceEntityId: bd83a256b8cb81a4b2adebb9bc9a7e77502d9bf41e001884a9587ae4f4a6b063
-- compiler key: bd83a256b8cb81a4b2adebb9bc9a7e77502d9bf41e001884a9587ae4f4a6b063 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.xm_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/xm/agg.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'agg.malloy'

#@ persist name="xm_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}
