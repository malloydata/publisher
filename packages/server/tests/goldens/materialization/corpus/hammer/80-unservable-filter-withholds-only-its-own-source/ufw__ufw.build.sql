-- hammer/80-unservable-filter-withholds-only-its-own-source/ufw/ufw.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source big_orders
-- sourceID: big_orders@<hammer>/ufw/ufw.malloy
-- connection: orders_pg
-- sourceEntityId: 83944763a65b1e5004f496d045a8c989a10a29326207ec9f9d608a898a5ce016
-- compiler key: 83944763a65b1e5004f496d045a8c989a10a29326207ec9f9d608a898a5ce016 (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_id" as "order_id",
   base."amount" as "amount",
   base."region_id" as "region_id"
FROM (SELECT order_id, amount, region_id FROM public.ufw_orders) as base
WHERE base."amount">=100

-- ==== source north_orders
-- sourceID: north_orders@<hammer>/ufw/ufw.malloy
-- connection: orders_pg
-- sourceEntityId: b81a255aaeabcf661ae7d0b1587011606b7fc762027cfb8206490cd1c5b6e0fb
-- compiler key: b81a255aaeabcf661ae7d0b1587011606b7fc762027cfb8206490cd1c5b6e0fb (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_id" as "order_id",
   base."amount" as "amount",
   base."region_id" as "region_id"
FROM (SELECT order_id, amount, region_id FROM public.ufw_orders) as base
 INNER JOIN public.ufw_regions AS regions_0
  ON base."region_id"=regions_0."region_id"
WHERE regions_0."region_name"='North'

-- generated files

-- ==== <hammer>/ufw/ufw.malloy
##! experimental.persistence

source: regions is orders_pg.table('public.ufw_regions')

                         
source: big_orders is orders_pg.sql('SELECT order_id, amount, region_id FROM public.ufw_orders') extend {
  where: amount >= 100

  view: by_region is {
    group_by: region_id
    aggregate: total is amount.sum()
    order_by: region_id asc
  }
}

                           
source: north_orders is orders_pg.sql('SELECT order_id, amount, region_id FROM public.ufw_orders') extend {
  join_one: regions on region_id = regions.region_id
  where: regions.region_name = 'North'
}

-- ==== <hammer>/ufw/ufw.malloy.materialize.malloy
##! experimental.persistence
import { big_orders__mat__base is big_orders } from 'ufw.malloy'
import { north_orders__mat__base is north_orders } from 'ufw.malloy'

#@ persist name="ufw_big"
source: big_orders__mat is big_orders__mat__base -> {
  select:
    order_id,
    amount,
    region_id
}

#@ persist name="ufw_north"
source: north_orders__mat is north_orders__mat__base -> {
  select:
    order_id,
    amount,
    region_id
}
