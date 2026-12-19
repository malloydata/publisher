-- hammer/81-filter-through-a-materialized-join-still-filters/fmj/fmj.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source big_orders
-- sourceID: big_orders@<hammer>/fmj/fmj.malloy
-- connection: orders_pg
-- sourceEntityId: 78486fd836fe311a87a555c592c1adbafc2b548d6c37963a5470864c04a6271b
-- compiler key: 20cbf8a728c69cdcdc50194c7da4b5e36de9e9fbaecdf74e229d32927e58c604
-- build SQL:
SELECT order_id, amount, region_id FROM public.fmj_orders

-- ==== source broken_orders
-- sourceID: broken_orders@<hammer>/fmj/fmj.malloy
-- connection: orders_pg
-- sourceEntityId: e7c07631c2d2ebcea4046c49827592d11d7ea72ec908f46fc9a1141cb34ca6ed
-- compiler key: 20cbf8a728c69cdcdc50194c7da4b5e36de9e9fbaecdf74e229d32927e58c604
-- build SQL:
SELECT order_id, amount, region_id FROM public.fmj_orders

-- ==== source north_orders
-- sourceID: north_orders@<hammer>/fmj/fmj.malloy
-- connection: orders_pg
-- sourceEntityId: 65b92e97319d6b8db8f5c460dae471b06ae876c565584e9286b8385e3d2ebb44
-- compiler key: 20cbf8a728c69cdcdc50194c7da4b5e36de9e9fbaecdf74e229d32927e58c604
-- build SQL:
SELECT order_id, amount, region_id FROM public.fmj_orders

-- ==== source regions
-- sourceID: regions@<hammer>/fmj/fmj.malloy
-- connection: orders_pg
-- sourceEntityId: a9f7c421535895c76ee6dd6453ae18f57669d8f8d440c1f8138a5bd6a0e41ea4
-- compiler key: 41bb2149613988fd939c3f76d037a9ec4589048c3c09a8114c553f10828b2e3e
-- build SQL:
SELECT region_id, region_name FROM public.fmj_regions

-- generated files

-- ==== <hammer>/fmj/fmj.malloy
##! experimental.persistence

                               
source: regions is orders_pg.sql('SELECT region_id, region_name FROM public.fmj_regions')

source: tiers is orders_pg.table('public.fmj_tiers')

                           
source: north_orders is orders_pg.sql('SELECT order_id, amount, region_id FROM public.fmj_orders') extend {
  join_one: regions on region_id = regions.region_id
  where: regions.region_name = 'North'
}

                            
source: broken_orders is orders_pg.sql('SELECT order_id, amount, region_id FROM public.fmj_orders') extend {
  join_one: tiers on region_id = tiers.region_id
  where: tiers.tier_name = 'Gold'
}

                         
source: big_orders is orders_pg.sql('SELECT order_id, amount, region_id FROM public.fmj_orders') extend {
  where: amount >= 100
}

-- ==== <hammer>/fmj/fmj.malloy.0.materialize-build.malloy
##! experimental.persistence

                               
import { regions__mat } from 'fmj.malloy.0.materialize-level.malloy'
source: regions is regions__mat

source: tiers is orders_pg.table('public.fmj_tiers')

                           
source: north_orders is orders_pg.sql('SELECT order_id, amount, region_id FROM public.fmj_orders') extend {
  join_one: regions on region_id = regions.region_id
  where: regions.region_name = 'North'
}

                            
source: broken_orders is orders_pg.sql('SELECT order_id, amount, region_id FROM public.fmj_orders') extend {
  join_one: tiers on region_id = tiers.region_id
  where: tiers.tier_name = 'Gold'
}

                         
source: big_orders is orders_pg.sql('SELECT order_id, amount, region_id FROM public.fmj_orders') extend {
  where: amount >= 100
}

-- ==== <hammer>/fmj/fmj.malloy.0.materialize-level.malloy
##! experimental.persistence
import { big_orders__mat__base is big_orders } from 'fmj.malloy'
import { broken_orders__mat__base is broken_orders } from 'fmj.malloy'
import { regions__mat__base is regions } from 'fmj.malloy'

#@ persist name="fmj_big"
source: big_orders__mat is big_orders__mat__base

#@ persist name="fmj_broken"
source: broken_orders__mat is broken_orders__mat__base

#@ persist name="fmj_regions_t"
source: regions__mat is regions__mat__base

-- ==== <hammer>/fmj/fmj.malloy.1.materialize-level.malloy
##! experimental.persistence
import { north_orders__mat__base is north_orders } from 'fmj.malloy.0.materialize-build.malloy'

#@ persist name="fmj_north"
source: north_orders__mat is north_orders__mat__base

-- ==== <hammer>/fmj/fmj.malloy.materialize.malloy
##! experimental.persistence
import { big_orders__mat, broken_orders__mat, regions__mat } from 'fmj.malloy.0.materialize-level.malloy'
import { north_orders__mat } from 'fmj.malloy.1.materialize-level.malloy'
