-- hammer/133-an-unexported-persist-source-is-refused/uxp/uxp.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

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

-- ==== <hammer>/uxp/uxp.malloy.materialize.malloy
##! experimental.persistence
import { r__mat__base is r } from 'uxp.malloy'

#@ persist name="uxp_r"
source: r__mat is r__mat__base -> {
  select:
    order_date
}
