-- hammer/102-a-persisted-extension-builds-its-own-table-under-strict/pex/pex.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/pex/pex.malloy
-- connection: orders_pg
-- sourceEntityId: b1a940c5542a0f609d3500eb03fcdcf7036c38aa52c3128fff6fa5581a60b7a3
-- compiler key: 17cb36d952527fcff3ca17d276e5b573eed7a5b49ec275e54a393ea7a356deea
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount",
     COUNT(1) as "num_orders"
  FROM public.pex_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount",
   base."num_orders" as "num_orders"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/pex/pex.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'pex.malloy'

#@ persist name="pex_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount,
    num_orders
}
