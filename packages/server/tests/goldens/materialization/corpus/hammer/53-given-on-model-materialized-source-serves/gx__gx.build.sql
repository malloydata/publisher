-- hammer/53-given-on-model-materialized-source-serves/gx/gx.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/gx/gx.malloy
-- connection: orders_pg
-- sourceEntityId: 19c121a556e1748bc01bb5f79e5378b4b843486fce7a0a05a6f962f539a6b036
-- compiler key: 19c121a556e1748bc01bb5f79e5378b4b843486fce7a0a05a6f962f539a6b036 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM public.gx_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total" as "total"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/gx/gx.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'gx.malloy'

#@ persist name="gx_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total
}
