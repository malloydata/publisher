-- hammer/77-extend-routes-to-the-base-table/erb/erb.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/erb/erb.malloy
-- connection: orders_pg
-- sourceEntityId: c4ac01f183fc3444b6124bb865eddbf8ffdd78d4c2ab2558384a24c25a03fc81
-- compiler key: c4ac01f183fc3444b6124bb865eddbf8ffdd78d4c2ab2558384a24c25a03fc81 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount",
     COUNT(1) as "num_orders"
  FROM public.erb_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount",
   base."num_orders" as "num_orders"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/erb/erb.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'erb.malloy'

#@ persist name="erb_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount,
    num_orders
}
