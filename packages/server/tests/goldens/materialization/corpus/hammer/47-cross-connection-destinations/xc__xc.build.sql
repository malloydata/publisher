-- hammer/47-cross-connection-destinations/xc/xc.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source a
-- sourceID: a@<hammer>/xc/xc.malloy
-- connection: orders_pg
-- sourceEntityId: d03f3258bd862108f5b80f2cf9a8df6168cdbd16acef45948725101095676270
-- compiler key: d03f3258bd862108f5b80f2cf9a8df6168cdbd16acef45948725101095676270 (the sourceEntityId)
-- build SQL:
SELECT 
   base."region" as "region",
   COALESCE(SUM(base."amount"),0) as "total"
FROM public.xc_orders as base
GROUP BY 1
ORDER BY 2 desc NULLS LAST

-- ==== source b
-- sourceID: b@<hammer>/xc/xc.malloy
-- connection: orders_pg
-- sourceEntityId: 8e4c34b6a1e9baa72f662ee6da149e30bc434dceb97e9705c31174b7eaae414d
-- compiler key: 8e4c34b6a1e9baa72f662ee6da149e30bc434dceb97e9705c31174b7eaae414d (the sourceEntityId)
-- build SQL:
SELECT 
   COALESCE(SUM(base."amount"),0) as "grand_total"
FROM public.xc_orders as base

-- generated files

-- ==== <hammer>/xc/xc.malloy
##! experimental.persistence
##! experimental.persistence

source: orders is orders_pg.table('public.xc_orders')

                                   
source: a is orders -> {
  group_by: region
  aggregate: total is amount.sum()
}

                                    
source: b is orders -> {
  aggregate: grand_total is amount.sum()
}

#@ persist name="xc_a" storage=lake
source: a__persist is a

#@ persist name="xc_b" storage=lake2
source: b__persist is b
