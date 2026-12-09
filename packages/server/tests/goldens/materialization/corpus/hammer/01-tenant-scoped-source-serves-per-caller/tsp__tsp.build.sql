-- hammer/01-tenant-scoped-source-serves-per-caller/tsp/tsp.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source orders
-- sourceID: orders@<hammer>/tsp/tsp.malloy
-- connection: orders_pg
-- sourceEntityId: 0b90ad49dc296f57936aa9f120a3712bc5b2338b710d3e1092d55721b930a6db
-- compiler key: 0b90ad49dc296f57936aa9f120a3712bc5b2338b710d3e1092d55721b930a6db (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."order_id" as "order_id",
     base."org_id" as "org_id"
  FROM (SELECT order_id, org_id, amount FROM public.tsp_orders) as base
)
SELECT 
   base."amount" as "amount",
   base."order_id" as "order_id",
   base."org_id" as "org_id"
FROM __stage0 as base
WHERE true

-- generated files

-- ==== <hammer>/tsp/tsp.malloy
##! experimental.persistence
##! experimental.givens

given:
  ORG_ID :: number is 1

source: raw is orders_pg.sql('SELECT order_id, org_id, amount FROM public.tsp_orders')

                              
source: orders is raw -> { select: * } extend {
  where: org_id = $ORG_ID
}

-- ==== <hammer>/tsp/tsp.malloy.0.materialize-build.malloy
##! experimental.persistence
##! experimental.givens

given:
  ORG_ID :: number is 1

source: raw is orders_pg.sql('SELECT order_id, org_id, amount FROM public.tsp_orders')

                              
source: orders is raw -> { select: * } extend {
  where: true
}

-- ==== <hammer>/tsp/tsp.malloy.materialize.malloy
##! experimental { persistence givens }
import { orders__mat__base is orders } from 'tsp.malloy.0.materialize-build.malloy'
import { ORG_ID } from 'tsp.malloy'

#@ persist name="tsp_orders_t"
source: orders__mat is orders__mat__base -> {
  select:
    amount,
    order_id,
    org_id
} extend {
  where: org_id = $ORG_ID
}
