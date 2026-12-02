-- hammer/118-an-orchestrator-can-refuse-the-warehouse-recompute/owr/owr.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/owr/owr.malloy
-- connection: orders_pg
-- sourceEntityId: 1997ed9b6f5e8e658f6671e2e85ab91fca60278f5f894dff7ae59251290160de
-- compiler key: 1997ed9b6f5e8e658f6671e2e85ab91fca60278f5f894dff7ae59251290160de (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   base."region_id" as "region_id",
   COALESCE(SUM(base."amount"),0) as "total_amount"
FROM public.owr_orders as base
GROUP BY 1,2
ORDER BY 1 desc NULLS LAST

-- generated files

-- ==== <hammer>/owr/owr.malloy (text 1 of 2)
##! experimental.persistence
##! experimental.persistence

source: orders is orders_pg.table('public.owr_orders')
source: regions is orders_pg.table('public.owr_regions')

                                        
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

#@ persist name="owr_daily" storage=lake
source: daily__persist is daily

#@ persist name="owr_rollup" storage=lake
source: rollup__persist is rollup

-- ==== <hammer>/owr/owr.malloy (text 2 of 2)
##! experimental.persistence
##! experimental.persistence

source: orders is orders_pg.table('public.owr_orders')
source: regions is orders_pg.table('public.owr_regions')

#@ persist name="owr_daily" storage=lake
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

#@ persist name="owr_rollup" storage=lake
source: rollup__persist is rollup
