-- hammer/22-skip-unchanged-and-force-refresh/sk/sk.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/sk/sk.malloy
-- connection: orders_pg
-- sourceEntityId: c5e7732b288d9b02b058e249304fdd35d887c8518be0b852bc37b7b91a6a756c
-- compiler key: c5e7732b288d9b02b058e249304fdd35d887c8518be0b852bc37b7b91a6a756c (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.sk_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/sk/sk.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'sk.malloy'

#@ persist name="sk_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}
