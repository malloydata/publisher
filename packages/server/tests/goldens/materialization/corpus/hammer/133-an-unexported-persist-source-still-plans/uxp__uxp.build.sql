-- hammer/133-an-unexported-persist-source-still-plans/uxp/uxp.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source q
-- sourceID: q@<hammer>/uxp/uxp.malloy
-- connection: orders_pg
-- sourceEntityId: b15e6875eea713c93b2eb1f6b69195a23fd62c6eed9033ab465e3a2c48b01fa4
-- compiler key: b15e6875eea713c93b2eb1f6b69195a23fd62c6eed9033ab465e3a2c48b01fa4 (the sourceEntityId)
-- build SQL:
SELECT 
   base."region" as "region"
FROM public.uxp_orders as base
GROUP BY 1
ORDER BY 1 asc NULLS LAST

-- ==== source r
-- sourceID: r@<hammer>/uxp/uxp.malloy
-- connection: orders_pg
-- sourceEntityId: b05ff593c05baa5c661267ddc1867e6e45221c23710dd944fe0ad9bc4b18b85c
-- compiler key: b05ff593c05baa5c661267ddc1867e6e45221c23710dd944fe0ad9bc4b18b85c (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date"
FROM public.uxp_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- generated files

-- ==== <hammer>/uxp/uxp.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.uxp_orders')

                       
source: q is orders -> { group_by: region }

                       
source: r is orders -> { group_by: order_date }

export { r }
// exported for Publisher's generated build only
export { q }

-- ==== <hammer>/uxp/uxp.malloy.materialize.malloy
##! experimental.persistence
import { q__mat__base is q } from 'uxp.malloy'
import { r__mat__base is r } from 'uxp.malloy'

#@ persist name="uxp_q"
source: q__mat is q__mat__base

#@ persist name="uxp_r"
source: r__mat is r__mat__base
