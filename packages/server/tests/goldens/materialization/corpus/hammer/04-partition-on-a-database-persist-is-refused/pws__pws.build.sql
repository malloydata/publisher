-- hammer/04-partition-on-a-database-persist-is-refused/pws/pws.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source orders
-- sourceID: orders@<hammer>/pws/pws.malloy
-- connection: orders_pg
-- sourceEntityId: 3157cc138d3e49cc3ea6da036c2b191062817a730c5b50aba0a3a940dbf02804
-- compiler key: 3157cc138d3e49cc3ea6da036c2b191062817a730c5b50aba0a3a940dbf02804 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."order_id" as "order_id",
     base."org_id" as "org_id"
  FROM (SELECT order_id, org_id, amount FROM public.pws_orders) as base
)
SELECT 
   base."amount" as "amount",
   base."order_id" as "order_id",
   base."org_id" as "org_id"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/pws/pws.malloy
##! experimental.persistence

source: raw is orders_pg.sql('SELECT order_id, org_id, amount FROM public.pws_orders')

                                               
source: orders is raw -> { select: * }

-- ==== <hammer>/pws/pws.malloy.materialize.malloy
##! experimental.persistence
import { orders__mat__base is orders } from 'pws.malloy'

#@ persist name="pws_orders"
source: orders__mat is orders__mat__base -> {
  select:
    amount,
    order_id,
    org_id
}
