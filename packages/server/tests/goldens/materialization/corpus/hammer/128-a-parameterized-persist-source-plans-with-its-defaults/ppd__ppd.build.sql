-- hammer/128-a-parameterized-persist-source-plans-with-its-defaults/ppd/ppd.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source by_region
-- sourceID: by_region@<hammer>/ppd/ppd.malloy
-- connection: orders_pg
-- sourceEntityId: 0152ae1eb6a50fa2386ca594667a4d33f22645e844a852bae658e4d278f0ceaa
-- compiler key: 3f5d3cd9fc79562ac7317ed4c68839393fcd29554b09f073592a974c16747eb9
-- build SQL:
SELECT 
   base."region" as "region",
   COALESCE(SUM(base."amount"),0) as "total"
FROM public.ppd_orders as base
GROUP BY 1
ORDER BY 2 desc NULLS LAST

-- ==== source by_region_lake
-- sourceID: by_region_lake@<hammer>/ppd/ppd.malloy
-- connection: orders_pg
-- sourceEntityId: 93225f1b9314ef0f1bc859d99c1285f0c859917a7554c3571d3ebc90731d02a2
-- compiler key: 3f5d3cd9fc79562ac7317ed4c68839393fcd29554b09f073592a974c16747eb9
-- build SQL:
SELECT 
   base."region" as "region",
   COALESCE(SUM(base."amount"),0) as "total"
FROM public.ppd_orders as base
GROUP BY 1
ORDER BY 2 desc NULLS LAST

-- generated files

-- ==== <hammer>/ppd/ppd.malloy
##! experimental { persistence parameters }

source: orders is orders_pg.table('public.ppd_orders')

                               
source: by_region(since::date is @2026-01-01, at::timestamp is @2026-01-01 00:00:00) is orders -> {
  group_by: region
  aggregate: total is amount.sum()
}

                          
source: by_region_lake(since::date is @2026-01-01) is orders -> {
  group_by: region
  aggregate: total is amount.sum()
}

                             
source: by_region_unbound(tenant::string) is orders -> {
  group_by: region
  aggregate: total is amount.sum()
}

-- ==== <hammer>/ppd/ppd.malloy.materialize.malloy
##! experimental.persistence
import { by_region__mat__base is by_region } from 'ppd.malloy'
import { by_region_lake__mat__base is by_region_lake } from 'ppd.malloy'

#@ persist name="ppd_by_region"
source: by_region__mat is by_region__mat__base

#@ persist name="ppd_lake"
source: by_region_lake__mat is by_region_lake__mat__base
