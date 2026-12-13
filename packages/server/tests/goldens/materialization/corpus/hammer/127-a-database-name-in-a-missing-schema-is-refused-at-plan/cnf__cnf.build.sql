-- hammer/127-a-database-name-in-a-missing-schema-is-refused-at-plan/cnf/cnf.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily_orders
-- sourceID: daily_orders@<hammer>/cnf/cnf.malloy
-- connection: orders_pg
-- sourceEntityId: dec88f11d2e10bd21b47fa044f9c96529bec7787f5298f6782405f9def186520
-- compiler key: dec88f11d2e10bd21b47fa044f9c96529bec7787f5298f6782405f9def186520 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.cnf_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/cnf/cnf.malloy.materialize.malloy
##! experimental.persistence
import { daily_orders__mat__base is daily_orders } from 'cnf.malloy'

#@ persist name="cnf_reports.daily_orders"
source: daily_orders__mat is daily_orders__mat__base -> {
  select:
    order_date,
    total_amount
}
