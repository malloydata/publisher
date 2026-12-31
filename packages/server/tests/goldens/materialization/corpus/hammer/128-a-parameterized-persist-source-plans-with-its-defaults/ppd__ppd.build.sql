-- hammer/128-a-parameterized-persist-source-plans-with-its-defaults/ppd/ppd.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source by_region
-- sourceID: by_region@<hammer>/ppd/ppd.malloy
-- connection: orders_pg
-- sourceEntityId: 0152ae1eb6a50fa2386ca594667a4d33f22645e844a852bae658e4d278f0ceaa
-- compiler key: 882f537b29a83b6e67242d54a895646954ad1dd0c728bb7c207c9a0ba133beb1
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region" as "region",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM public.ppd_orders as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."region" as "region",
   base."total" as "total"
FROM __stage0 as base

-- ==== source by_region_lake
-- sourceID: by_region_lake@<hammer>/ppd/ppd.malloy
-- connection: orders_pg
-- sourceEntityId: 93225f1b9314ef0f1bc859d99c1285f0c859917a7554c3571d3ebc90731d02a2
-- compiler key: 882f537b29a83b6e67242d54a895646954ad1dd0c728bb7c207c9a0ba133beb1
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region" as "region",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM public.ppd_orders as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."region" as "region",
   base."total" as "total"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/ppd/ppd.malloy.materialize.malloy
##! experimental.persistence
import { by_region__mat__base is by_region } from 'ppd.malloy'
import { by_region_lake__mat__base is by_region_lake } from 'ppd.malloy'

#@ persist name="ppd_by_region"
source: by_region__mat is by_region__mat__base -> {
  select:
    region,
    total
}

#@ persist name="ppd_lake"
source: by_region_lake__mat is by_region_lake__mat__base -> {
  select:
    region,
    total
}
