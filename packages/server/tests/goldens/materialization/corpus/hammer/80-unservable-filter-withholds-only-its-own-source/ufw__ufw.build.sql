-- hammer/80-unservable-filter-withholds-only-its-own-source/ufw/ufw.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source big_orders
-- sourceID: big_orders@<hammer>/ufw/ufw.malloy
-- connection: orders_pg
-- sourceEntityId: e0d50ea5b11bf6b945381eeb528185556dddc0bc16c0dc9e9f6b242d53742b33
-- compiler key: ce93f068a04f2bc1d492bc4e4076e4254c853603a798d714265a7f93370a6b08
-- build SQL:
SELECT order_id, amount, region_id FROM public.ufw_orders

-- ==== source north_orders
-- sourceID: north_orders@<hammer>/ufw/ufw.malloy
-- connection: orders_pg
-- sourceEntityId: 5d0f530e2598ab3731a1b59d7fb6e793179f1826a67c2427784d81691780a510
-- compiler key: ce93f068a04f2bc1d492bc4e4076e4254c853603a798d714265a7f93370a6b08
-- build SQL:
SELECT order_id, amount, region_id FROM public.ufw_orders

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
source: big_orders__mat is big_orders__mat__base

#@ persist name="ufw_north"
source: north_orders__mat is north_orders__mat__base
