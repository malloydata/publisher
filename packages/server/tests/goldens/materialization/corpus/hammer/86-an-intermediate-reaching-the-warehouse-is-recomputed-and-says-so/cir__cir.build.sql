-- hammer/86-an-intermediate-reaching-the-warehouse-is-recomputed-and-says-so/cir/cir.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/cir/cir.malloy
-- connection: orders_pg
-- sourceEntityId: 33320394f8188366ea042c3ac0534847d382e4269c7996535f2af388271ab36c
-- compiler key: 33320394f8188366ea042c3ac0534847d382e4269c7996535f2af388271ab36c (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   base."region_id" as "region_id",
   COALESCE(SUM(base."amount"),0) as "total_amount"
FROM public.cir_orders as base
GROUP BY 1,2
ORDER BY 1 desc NULLS LAST

-- generated files

-- ==== <hammer>/cir/cir.malloy (text 1 of 2)
##! experimental.persistence
##! experimental.persistence

source: orders is orders_pg.table('public.cir_orders')
source: regions is orders_pg.table('public.cir_regions')

                                        
source: daily is orders -> {
  group_by: order_date, region_id
  aggregate: total_amount is amount.sum()
}

source: daily_regional is daily extend {
  join_one: r is regions on region_id = r.region_id
}

                                         
source: rollup is daily_regional -> {
  group_by: region is r.region
  aggregate: grand_total is total_amount.sum()
}

#@ persist name="cir_daily" storage=lake
source: daily__persist is daily

#@ persist name="cir_rollup" storage=lake
source: rollup__persist is rollup

-- ==== <hammer>/cir/cir.malloy (text 2 of 2)
##! experimental.persistence
##! experimental.persistence

source: orders is orders_pg.table('public.cir_orders')
source: regions is orders_pg.table('public.cir_regions')

#@ persist name="cir_daily" storage=lake
source: daily is orders -> {
  group_by: order_date, region_id
  aggregate: total_amount is amount.sum()
}

source: daily_regional is daily extend {
  join_one: r is regions on region_id = r.region_id
}

                                         
source: rollup is daily_regional -> {
  group_by: region is r.region
  aggregate: grand_total is total_amount.sum()
}

#@ persist name="cir_rollup" storage=lake
source: rollup__persist is rollup
