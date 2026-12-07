-- hammer/98-a-wrapper-with-access-modifiers-serves-from-storage/wam/wam.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/wam/wam.malloy
-- connection: orders_pg
-- sourceEntityId: 10206f0357d3f7431c9c816eb4a05b9801fc6f7068fc8553a355d2d56e704952
-- compiler key: 10206f0357d3f7431c9c816eb4a05b9801fc6f7068fc8553a355d2d56e704952 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount",
     COUNT(1) as "order_count"
  FROM public.wam_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount",
   base."order_count" as "order_count"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/wam/wam.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'wam.malloy'

#@ persist name="wam_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount,
    order_count
}
