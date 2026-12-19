-- hammer/49-persist-without-flag-served-live/pwf/pwf.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/pwf/pwf.malloy
-- connection: orders_pg
-- sourceEntityId: f1b8665fc5f90ddb158366c688e6f97f4c4519a27c9628b64a9131a12f78b54c
-- compiler key: f1b8665fc5f90ddb158366c688e6f97f4c4519a27c9628b64a9131a12f78b54c (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.pwf_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/pwf/pwf.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'pwf.malloy'

#@ persist name="pwf_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}
