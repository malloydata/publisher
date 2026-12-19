-- hammer/06-operator-generational/dop/dop.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily_orders
-- sourceID: daily_orders@<hammer>/dop/dop.malloy
-- connection: orders_pg
-- sourceEntityId: 2f644c6522480bb332d78e8fd458c014ae1f6df6a8a0998826e13dad8c3ea056
-- compiler key: 2f644c6522480bb332d78e8fd458c014ae1f6df6a8a0998826e13dad8c3ea056 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.dop_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/dop/dop.malloy.materialize.malloy
##! experimental.persistence
import { daily_orders__mat__base is daily_orders } from 'dop.malloy'

#@ persist name="dop_daily"
source: daily_orders__mat is daily_orders__mat__base -> {
  select:
    order_date,
    total_amount
}
