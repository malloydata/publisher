-- hammer/128-a-parameterized-persist-source-plans-with-its-defaults/ppd/ppd.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source by_region
-- sourceID: by_region@<hammer>/ppd/ppd.malloy
-- connection: orders_pg
-- sourceEntityId: b87c6558ccac8443094f2d2261a8104c149ee1919c88293a1d8167a6bc12b7c8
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
-- sourceEntityId: a90b45baeb9855dea351bcec60118d783c830a0826b305251812131a4ebd31d0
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
