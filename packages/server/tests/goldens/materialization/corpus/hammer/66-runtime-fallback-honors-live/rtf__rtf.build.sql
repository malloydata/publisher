-- hammer/66-runtime-fallback-honors-live/rtf/rtf.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/rtf/rtf.malloy
-- connection: orders_pg
-- sourceEntityId: 26be0139ba7b00cfe1acaed71f4263a445483115d9ee1d565226b9a94740c79d
-- compiler key: 26be0139ba7b00cfe1acaed71f4263a445483115d9ee1d565226b9a94740c79d (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM public.rtf_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total" as "total"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/rtf/rtf.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'rtf.malloy'

#@ persist name="rtf_daily" freshness.fallback="live"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total
}
