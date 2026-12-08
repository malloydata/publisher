-- hammer/20-two-schema-version-isolation/mzv1/mzv1.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/mzv1/mzv1.malloy
-- connection: orders_pg
-- sourceEntityId: 6440e1ed280c34031a7f4baa6e6de67ebc3cc582dd6174d4f4b572a9cc7e0ce4
-- compiler key: 6440e1ed280c34031a7f4baa6e6de67ebc3cc582dd6174d4f4b572a9cc7e0ce4 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.mz_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/mzv1/mzv1.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'mzv1.malloy'

#@ persist name="v1.daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}
