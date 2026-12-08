-- hammer/32-rebuild-on-model-change/rmc/rmc.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/rmc/rmc.malloy
-- connection: orders_pg
-- sourceEntityId: f3ab7b6a64348b814b500cb337bf07f8809080ea4a75698eae5c4f927c8db27e
-- compiler key: f3ab7b6a64348b814b500cb337bf07f8809080ea4a75698eae5c4f927c8db27e (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.rmc_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/rmc/rmc.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'rmc.malloy'

#@ persist name="rmc_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}
