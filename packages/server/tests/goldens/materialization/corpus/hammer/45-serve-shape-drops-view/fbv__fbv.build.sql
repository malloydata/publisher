-- hammer/45-serve-shape-drops-view/fbv/fbv.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source orders
-- sourceID: orders@<hammer>/fbv/fbv.malloy
-- connection: orders_pg
-- sourceEntityId: e56ae37301a4cdeba2b555dc80ffe3d6947ea81c94bd68198025b16ac9b8347a
-- compiler key: e56ae37301a4cdeba2b555dc80ffe3d6947ea81c94bd68198025b16ac9b8347a (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_id" as "order_id",
   base."amount" as "amount",
   base."region_id" as "region_id"
FROM public.fbv_orders as base
GROUP BY 1,2,3
ORDER BY 1 asc NULLS LAST

-- generated files

-- ==== <hammer>/fbv/fbv.malloy
##! experimental.persistence
##! experimental.persistence

source: regions is orders_pg.table('public.fbv_regions')

                                         
source: orders is orders_pg.table('public.fbv_orders') -> {
  group_by: order_id, amount, region_id
} extend {
  join_one: regions on region_id = regions.region_id
  view: by_region is {
    group_by: regions.region_name
    aggregate: total is amount.sum()
    order_by: region_name asc
  }
}

#@ persist name="fbv_orders" storage=lake
source: orders__persist is orders
