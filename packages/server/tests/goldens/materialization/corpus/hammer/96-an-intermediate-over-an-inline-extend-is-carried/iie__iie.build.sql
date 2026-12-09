-- hammer/96-an-intermediate-over-an-inline-extend-is-carried/iie/iie.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/iie/iie.malloy
-- connection: orders_pg
-- sourceEntityId: 4155fdf0ab3dd8d1ba60d72f57db185cac77c3f93974a7b4665158ccad9da0cd
-- compiler key: 4155fdf0ab3dd8d1ba60d72f57db185cac77c3f93974a7b4665158ccad9da0cd (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region_id" as "region_id",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM public.iie_orders as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."region_id" as "region_id",
   base."total" as "total"
FROM __stage0 as base

-- ==== source regions_kept
-- sourceID: regions_kept@<hammer>/iie/iie.malloy
-- connection: orders_pg
-- sourceEntityId: a8fa2cbfb2563a3a726aca6c93d105b6fcc697822206f90a5387f943d1244c64
-- compiler key: a8fa2cbfb2563a3a726aca6c93d105b6fcc697822206f90a5387f943d1244c64 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region" as "region",
     base."region_id" as "region_id"
  FROM public.iie_regions as base
)
SELECT 
   base."region" as "region",
   base."region_id" as "region_id"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/iie/iie.malloy
-- connection: orders_pg
-- sourceEntityId: 8ea8af4a5d30ca37dac62a44a7670117869f70e03bddf07ab3410324f52a9f83
-- compiler key: 8ea8af4a5d30ca37dac62a44a7670117869f70e03bddf07ab3410324f52a9f83 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region_id" as "region_id",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM public.iie_orders as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."region" as "region",
     base."region_id" as "region_id"
  FROM public.iie_regions as base
)
, __stage2 AS (
  SELECT 
     r_0."region" as "region",
     COALESCE(SUM(base."total"),0) as "total"
  FROM __stage0 as base
   LEFT JOIN __stage1 AS r_0
    ON base."region_id"=r_0."region_id"
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
, __stage3 AS (
  SELECT 
     base."region" as "region",
     COALESCE(SUM(base."total"),0) as "grand_total"
  FROM __stage2 as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."region" as "region",
   base."grand_total" as "grand_total"
FROM __stage3 as base

-- generated files

-- ==== <hammer>/iie/iie.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.iie_orders')
source: regions is orders_pg.table('public.iie_regions')

                           
source: daily is orders -> {
  group_by: region_id
  aggregate: total is amount.sum()
}

                               
source: regions_kept is regions -> { select: * }

source: hits is (daily extend {
  join_one: r is regions_kept on region_id = r.region_id
}) -> {
  group_by: region is r.region
  aggregate: total is total.sum()
}

                            
source: rollup is hits -> {
  group_by: region
  aggregate: grand_total is total.sum()
}

-- ==== <hammer>/iie/iie.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'iie.malloy'
import { regions_kept__mat__base is regions_kept } from 'iie.malloy'
import { rollup__mat__base is rollup } from 'iie.malloy'

#@ persist name="iie_daily"
source: daily__mat is daily__mat__base -> {
  select:
    region_id,
    total
}

#@ persist name="iie_regions_t"
source: regions_kept__mat is regions_kept__mat__base -> {
  select:
    region,
    region_id
}

#@ persist name="iie_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    region,
    grand_total
}
