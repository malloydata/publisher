-- hammer/88-an-upstream-in-another-destination-is-a-missing-upstream-not-a-shape-miss/cxd/cxd.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/cxd/cxd.malloy
-- connection: orders_pg
-- sourceEntityId: b40cd8b36d53ed352c7c14a83f7d636b2b4e9a811891d765f1233163d38cf20c
-- compiler key: b40cd8b36d53ed352c7c14a83f7d636b2b4e9a811891d765f1233163d38cf20c (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total_amount"
FROM public.cxd_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- generated files

-- ==== <hammer>/cxd/cxd.malloy (text 1 of 2)
##! experimental.persistence
##! experimental.persistence

source: orders is orders_pg.table('public.cxd_orders')

                                        
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}

source: daily_wide is daily -> { select: * } extend {
  dimension: big_day is total_amount > 100
}

                                        
source: rollup is daily_wide -> {
  aggregate: grand_total is total_amount.sum()
}

#@ persist name="cxd_daily" storage=lake
source: daily__persist is daily

#@ persist name="cxd_rollup" storage=far
source: rollup__persist is rollup

-- ==== <hammer>/cxd/cxd.malloy (text 2 of 2)
##! experimental.persistence
##! experimental.persistence

source: orders is orders_pg.table('public.cxd_orders')

#@ persist name="cxd_daily" storage=lake
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}

source: daily_wide is daily -> { select: * } extend {
  dimension: big_day is total_amount > 100
}

                                        
source: rollup is daily_wide -> {
  aggregate: grand_total is total_amount.sum()
}

#@ persist name="cxd_rollup" storage=far
source: rollup__persist is rollup
