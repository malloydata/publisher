-- hammer/128-a-parameterized-persist-source-plans-with-its-defaults/ppd/ppd.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source by_region
-- sourceID: by_region@<hammer>/ppd/ppd.malloy
-- connection: orders_pg
-- sourceEntityId: f6d0d83dd93c3646eac596da34fa50c71d39ff74397c1df6b15c050b1dacb808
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
-- sourceEntityId: f6384e21435f4c83f3fb3b47e8ba6c92366627d2b6d796f63c7e670923dff47d
-- compiler key: 3f5d3cd9fc79562ac7317ed4c68839393fcd29554b09f073592a974c16747eb9
-- build SQL:
SELECT 
   base."region" as "region",
   COALESCE(SUM(base."amount"),0) as "total"
FROM public.ppd_orders as base
GROUP BY 1
ORDER BY 2 desc NULLS LAST

-- ==== source by_region_unbound
-- sourceID: by_region_unbound@<hammer>/ppd/ppd.malloy
-- connection: orders_pg
-- sourceEntityId: 0732fba106b93e360af4e2fe5bed75360c5fd9cfe5cf63bf5f22af7fee48e3d1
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
##! experimental.persistence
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

#@ persist name="ppd_by_region"
source: by_region__persist(since::date is @2026-01-01, at::timestamp is @2026-01-01 00:00:00) is by_region(since is since, at is at)

#@ persist name="ppd_lake" storage=lake
source: by_region_lake__persist(since::date is @2026-01-01) is by_region_lake(since is since)

#@ persist name="ppd_unbound" storage=lake
source: by_region_unbound__persist(tenant::string) is by_region_unbound(tenant is tenant)
