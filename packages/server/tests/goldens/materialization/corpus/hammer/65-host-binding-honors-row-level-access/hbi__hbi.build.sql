-- hammer/65-host-binding-honors-row-level-access/hbi/hbi.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source all_rollup
-- sourceID: all_rollup@<hammer>/hbi/hbi.malloy
-- connection: orders_pg
-- sourceEntityId: cbed3369576da6cadf4546fc351f36a0090a791c1f5c40c0c34d9de18353e0cb
-- compiler key: cbed3369576da6cadf4546fc351f36a0090a791c1f5c40c0c34d9de18353e0cb (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region" as "region",
     COALESCE(SUM(base."amount"),0) as "t"
  FROM public.hbi_orders as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."region" as "region",
   base."t" as "t"
FROM __stage0 as base

-- ==== source scoped_rollup
-- sourceID: scoped_rollup@<hammer>/hbi/hbi.malloy
-- connection: orders_pg
-- sourceEntityId: bc95057afb729d019e879fc70e106f179e3404857d540588e1f06a394e82a99f
-- compiler key: bc95057afb729d019e879fc70e106f179e3404857d540588e1f06a394e82a99f (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region" as "region",
     COALESCE(SUM(base."amount"),0) as "t"
  FROM public.hbi_orders as base
  WHERE base."region" = 'US'
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."region" as "region",
   base."t" as "t"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/hbi/hbi.malloy.materialize.malloy
##! experimental.persistence
import { all_rollup__mat__base is all_rollup } from 'hbi.malloy'
import { scoped_rollup__mat__base is scoped_rollup } from 'hbi.malloy'

#@ persist name="hbi_all"
source: all_rollup__mat is all_rollup__mat__base -> {
  select:
    region,
    t
}

#@ persist name="hbi_scoped"
source: scoped_rollup__mat is scoped_rollup__mat__base -> {
  select:
    region,
    t
}
