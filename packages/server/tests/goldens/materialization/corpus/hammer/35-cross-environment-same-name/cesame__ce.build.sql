-- hammer/35-cross-environment-same-name/cesame/ce.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/cesame/ce.malloy
-- connection: orders_pg
-- sourceEntityId: 20c39c49f643704e8f6fbeb6fbc33f8337a34fb57c85ba7cf6033b3acb1b12ae
-- compiler key: 20c39c49f643704e8f6fbeb6fbc33f8337a34fb57c85ba7cf6033b3acb1b12ae (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.ce_orders_e1 as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/cesame/ce.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'ce.malloy'

#@ persist name="ce_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}
