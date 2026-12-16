-- hammer/50-database-restart-survival/cs/cs.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/cs/cs.malloy
-- connection: orders_pg
-- sourceEntityId: 0de2d2580cbbde2b450f78252dceab4821ee066800f0a53457de14c66942c146
-- compiler key: 0de2d2580cbbde2b450f78252dceab4821ee066800f0a53457de14c66942c146 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.cs_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/cs/cs.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'cs.malloy'

#@ persist name="cs_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}
