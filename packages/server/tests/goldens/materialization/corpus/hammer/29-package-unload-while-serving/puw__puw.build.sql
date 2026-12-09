-- hammer/29-package-unload-while-serving/puw/puw.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/puw/puw.malloy
-- connection: orders_pg
-- sourceEntityId: 248dc7978b9b8a5fe8a22cc570429c79c112b5a45c39b5413c4df9705df78bb3
-- compiler key: 248dc7978b9b8a5fe8a22cc570429c79c112b5a45c39b5413c4df9705df78bb3 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.puw_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/puw/puw.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'puw.malloy'

#@ persist name="puw_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}
