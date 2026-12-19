-- hammer/44-delete-run-then-drop-table/gc/gc.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/gc/gc.malloy
-- connection: orders_pg
-- sourceEntityId: 536d7701bdff9fe93b9d56982804827eb48c4cd563933d6e879cb030ec782950
-- compiler key: 536d7701bdff9fe93b9d56982804827eb48c4cd563933d6e879cb030ec782950 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.gc_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/gc/gc.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'gc.malloy'

#@ persist name="gc_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}
