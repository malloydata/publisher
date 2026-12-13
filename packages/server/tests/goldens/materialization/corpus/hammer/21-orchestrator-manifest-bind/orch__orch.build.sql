-- hammer/21-orchestrator-manifest-bind/orch/orch.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/orch/orch.malloy
-- connection: orders_pg
-- sourceEntityId: 17a629ec5ccb534877e0182a75e58dd0faf9746e158cecbdd41df78a977f8fa0
-- compiler key: 17a629ec5ccb534877e0182a75e58dd0faf9746e158cecbdd41df78a977f8fa0 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.orch_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/orch/orch.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'orch.malloy'

#@ persist name="orch_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}
