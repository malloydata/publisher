-- hammer/56-extended-source-inherits-persist-database/esc/esc.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/esc/esc.malloy
-- connection: orders_pg
-- sourceEntityId: d7a2cd2ced9af53d2a314a49fbb60f101666fb1c246b34cd74ce417c65aef624
-- compiler key: d7a2cd2ced9af53d2a314a49fbb60f101666fb1c246b34cd74ce417c65aef624 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount",
     COUNT(1) as "num_orders"
  FROM public.esc_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount",
   base."num_orders" as "num_orders"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/esc/esc.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'esc.malloy'

#@ persist name="esc_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount,
    num_orders
}
