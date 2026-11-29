-- hammer/98-a-wrapper-with-access-modifiers-serves-from-storage/wam/wam.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/wam/wam.malloy
-- connection: orders_pg
-- sourceEntityId: cc710004d299e3cb91b211b5a8888419505331d88ca56fc90b113f755f97daa3
-- compiler key: cc710004d299e3cb91b211b5a8888419505331d88ca56fc90b113f755f97daa3 (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total_amount",
   COUNT(1) as "order_count"
FROM public.wam_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- generated files

-- ==== <hammer>/wam/wam.malloy
##! experimental.persistence
##! experimental { persistence, access_modifiers }

source: orders is orders_pg.table('public.wam_orders')

                                        
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
  aggregate: order_count is count()
}

source: daily_public is daily -> { select: * } include {
  public:
    order_date
    total_amount
}

#@ persist name="wam_daily" storage=lake
source: daily__persist is daily
