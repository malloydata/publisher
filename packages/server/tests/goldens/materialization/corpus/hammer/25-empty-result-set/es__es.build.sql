-- hammer/25-empty-result-set/es/es.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source big_orders
-- sourceID: big_orders@<hammer>/es/es.malloy
-- connection: orders_pg
-- sourceEntityId: 4f55b2a704a21a8324db057f4798f6c999b92698b1b8993bb7a18fbbc6df567a
-- compiler key: 4f55b2a704a21a8324db057f4798f6c999b92698b1b8993bb7a18fbbc6df567a (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.es_orders as base
  WHERE base."amount">1000000
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/es/es.malloy.materialize.malloy
##! experimental.persistence
import { big_orders__mat__base is big_orders } from 'es.malloy'

#@ persist name="es_big"
source: big_orders__mat is big_orders__mat__base -> {
  select:
    order_date,
    total_amount
}
