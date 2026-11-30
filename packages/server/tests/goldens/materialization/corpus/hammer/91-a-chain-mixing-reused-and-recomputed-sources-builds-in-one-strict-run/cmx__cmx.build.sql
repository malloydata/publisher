-- hammer/91-a-chain-mixing-reused-and-recomputed-sources-builds-in-one-strict-run/cmx/cmx.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/cmx/cmx.malloy
-- connection: orders_pg
-- sourceEntityId: 6c78dad00d882fc718ce688bee839aa9a7f485814d626bdee75c57e674110350
-- compiler key: 6c78dad00d882fc718ce688bee839aa9a7f485814d626bdee75c57e674110350 (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   base."region_id" as "region_id",
   COALESCE(SUM(base."amount"),0) as "total_amount"
FROM public.cmx_orders as base
GROUP BY 1,2
ORDER BY 1 desc NULLS LAST

-- generated files

-- ==== <hammer>/cmx/cmx.malloy (text 1 of 2)
##! experimental.persistence
##! experimental.persistence

source: orders is orders_pg.table('public.cmx_orders')
source: regions is orders_pg.table('public.cmx_regions')

                                        
source: daily is orders -> {
  group_by: order_date, region_id
  aggregate: total_amount is amount.sum()
}

source: daily_regional is daily extend {
  join_one: r is regions on region_id = r.region_id
}

                                           
source: regional is daily_regional -> {
  group_by: region is r.region
  aggregate: total is total_amount.sum()
}

source: regional_wide is regional -> { select: * } extend {
  dimension: big is total > 300
}

                                          
source: summary is regional_wide -> {
  aggregate: grand_total is total.sum()
}

#@ persist name="cmx_daily" storage=lake
source: daily__persist is daily

#@ persist name="cmx_regional" storage=lake
source: regional__persist is regional

#@ persist name="cmx_summary" storage=lake
source: summary__persist is summary

-- ==== <hammer>/cmx/cmx.malloy (text 2 of 2)
##! experimental.persistence
##! experimental.persistence

source: orders is orders_pg.table('public.cmx_orders')
source: regions is orders_pg.table('public.cmx_regions')

#@ persist name="cmx_daily" storage=lake
source: daily is orders -> {
  group_by: order_date, region_id
  aggregate: total_amount is amount.sum()
}

source: daily_regional is daily extend {
  join_one: r is regions on region_id = r.region_id
}

#@ persist name="cmx_regional" storage=lake
source: regional is daily_regional -> {
  group_by: region is r.region
  aggregate: total is total_amount.sum()
}

source: regional_wide is regional -> { select: * } extend {
  dimension: big is total > 300
}

                                          
source: summary is regional_wide -> {
  aggregate: grand_total is total.sum()
}

#@ persist name="cmx_regional" storage=lake
source: regional__persist is regional

#@ persist name="cmx_summary" storage=lake
source: summary__persist is summary
