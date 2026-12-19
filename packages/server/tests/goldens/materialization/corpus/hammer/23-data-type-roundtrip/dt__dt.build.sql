-- hammer/23-data-type-roundtrip/dt/dt.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source all_rows
-- sourceID: all_rows@<hammer>/dt/dt.malloy
-- connection: orders_pg
-- sourceEntityId: 06523427c8f8157db74bd97e46b3ac417e328daf1306343633c25d9160362d94
-- compiler key: 06523427c8f8157db74bd97e46b3ac417e328daf1306343633c25d9160362d94 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."id" as "id",
     base."d" as "d",
     base."amt" as "amt",
     base."flag" as "flag",
     base."label" as "label"
  FROM public.dt_rows as base
  ORDER BY 1 ASC NULLS LAST
)
SELECT 
   base."id" as "id",
   base."d" as "d",
   base."amt" as "amt",
   base."flag" as "flag",
   base."label" as "label"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/dt/dt.malloy.materialize.malloy
##! experimental.persistence
import { all_rows__mat__base is all_rows } from 'dt.malloy'

#@ persist name="dt_all"
source: all_rows__mat is all_rows__mat__base -> {
  select:
    id,
    d,
    amt,
    flag,
    label
}
