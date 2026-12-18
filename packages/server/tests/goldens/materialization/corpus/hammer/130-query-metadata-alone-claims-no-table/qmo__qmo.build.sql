-- hammer/130-query-metadata-alone-claims-no-table/qmo/qmo.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source mq
-- sourceID: mq@<hammer>/qmo/qmo.malloy
-- connection: orders_pg
-- sourceEntityId: d30367c39bb0b372836bfb71bcff977377f333a248185ed28edfa3daa39f3a0d
-- compiler key: d30367c39bb0b372836bfb71bcff977377f333a248185ed28edfa3daa39f3a0d (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_id" as "order_id",
   base."region" as "region",
   base."order_date" as "order_date",
   base."amount" as "amount"
FROM public.qmo_orders as base

-- ==== source qm_base
-- sourceID: qm_base@<hammer>/qmo/qmo.malloy
-- connection: orders_pg
-- sourceEntityId: 78500386ed7698c950933b1ed3c268edb9a7e9a65431c6fde6410b841894103e
-- compiler key: 78500386ed7698c950933b1ed3c268edb9a7e9a65431c6fde6410b841894103e (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."order_date" as "order_date",
     base."order_id" as "order_id",
     base."region" as "region"
  FROM public.qmo_orders as base
)
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/qmo/qmo.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.qmo_orders')

                            
source: tagged_table is orders extend { dimension: one is 1 }

                            
source: tagged_query is orders -> { group_by: region }

#(materialize) name="qmo_mq"
                            
source: mq is orders extend { measure: n is count() }

#(materialize) name="qmo_base"
source: qm_base is orders -> { select: * }

                            
source: qm_ext is qm_base extend { dimension: two is 2 }

-- ==== <hammer>/qmo/qmo.malloy.materialize.malloy
##! experimental.persistence
import { mq__mat__base is mq } from 'qmo.malloy'
import { qm_base__mat__base is qm_base } from 'qmo.malloy'

#@ persist name="qmo_mq"
source: mq__mat is mq__mat__base -> {
  select:
    order_id,
    region,
    order_date,
    amount
}

#@ persist name="qmo_base"
source: qm_base__mat is qm_base__mat__base -> {
  select:
    amount,
    order_date,
    order_id,
    region
}
