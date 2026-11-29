-- hammer/02-partition-on-a-storage-persist-is-refused/pla/pla.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source orders
-- sourceID: orders@<hammer>/pla/pla.malloy
-- connection: orders_pg
-- sourceEntityId: 2dba74c60a5b45dae95c454cee72dc79452b923a0c23ba1d794aa8fb057a8a86
-- compiler key: 2dba74c60a5b45dae95c454cee72dc79452b923a0c23ba1d794aa8fb057a8a86 (the sourceEntityId)
-- build SQL:
SELECT 
   base."amount" as "amount",
   base."order_id" as "order_id",
   base."org_id" as "org_id"
FROM (SELECT order_id, org_id, amount FROM public.pla_orders) as base

-- generated files

-- ==== <hammer>/pla/pla.malloy
##! experimental.persistence
##! experimental.persistence
##! experimental.givens

given:
  ORG_ID :: number is 1

source: raw is orders_pg.sql('SELECT order_id, org_id, amount FROM public.pla_orders')

                                                            
source: orders is raw -> { select: * } extend {
  where: org_id = $ORG_ID
}

#@ persist name="pla_orders" storage=lake partition="org_id"
source: orders__persist is orders
