-- hammer/133-an-unexported-persist-source-still-plans/uxp/uxp.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source q
-- sourceID: q@<hammer>/uxp/uxp.malloy
-- connection: orders_pg
-- sourceEntityId: 0e937323362616fe9e0464b27f9b3356b5ad7c5a43dd8009d7e5b05b6a976ddc
-- compiler key: 0e937323362616fe9e0464b27f9b3356b5ad7c5a43dd8009d7e5b05b6a976ddc (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region" as "region"
  FROM public.uxp_orders as base
  GROUP BY 1
  ORDER BY 1 asc NULLS LAST
)
SELECT 
   base."region" as "region"
FROM __stage0 as base

-- ==== source r
-- sourceID: r@<hammer>/uxp/uxp.malloy
-- connection: orders_pg
-- sourceEntityId: 8098fa01338e318a8f81eb3b5d306e1775cd363da28168606cbc0cae75c46991
-- compiler key: 8098fa01338e318a8f81eb3b5d306e1775cd363da28168606cbc0cae75c46991 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date"
  FROM public.uxp_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/uxp/uxp.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.uxp_orders')

                       
source: q is orders -> { group_by: region }

                       
source: r is orders -> { group_by: order_date }

            

-- ==== <hammer>/uxp/uxp.malloy.materialize.malloy
##! experimental.persistence
import { q__mat__base is q } from 'uxp.malloy'
import { r__mat__base is r } from 'uxp.malloy'

#@ persist name="uxp_q"
source: q__mat is q__mat__base -> {
  select:
    region
}

#@ persist name="uxp_r"
source: r__mat is r__mat__base -> {
  select:
    order_date
}
