-- hammer/18-parameter-eligibility/f2b/f2b.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source high_value_daily
-- sourceID: high_value_daily@<hammer>/f2b/f2b.malloy
-- connection: orders_pg
-- sourceEntityId: 9e7034eac87bf441508559fc4279c17b73797315b568c870a3bba385b02f6d4b
-- compiler key: 9e7034eac87bf441508559fc4279c17b73797315b568c870a3bba385b02f6d4b (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM public.f2b_orders as base
  WHERE base."amount">=100
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total" as "total"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/f2b/f2b.malloy.materialize.malloy
##! experimental.persistence
import { high_value_daily__mat__base is high_value_daily } from 'f2b.malloy'

#@ persist name="f2b_high_value_daily"
source: high_value_daily__mat is high_value_daily__mat__base -> {
  select:
    order_date,
    total
}
