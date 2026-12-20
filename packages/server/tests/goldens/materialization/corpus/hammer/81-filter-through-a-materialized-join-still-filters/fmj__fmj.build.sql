-- hammer/81-filter-through-a-materialized-join-still-filters/fmj/fmj.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source big_orders
-- sourceID: big_orders@<hammer>/fmj/fmj.malloy
-- connection: orders_pg
-- sourceEntityId: 78486fd836fe311a87a555c592c1adbafc2b548d6c37963a5470864c04a6271b
-- compiler key: 61d7bd33ab338cc541e33c16ccd4b55b0af13c01f1c15a9435f3687268c75990
-- build SQL:
SELECT 
   base."order_id" as "order_id",
   base."amount" as "amount",
   base."region_id" as "region_id"
FROM (SELECT order_id, amount, region_id FROM public.fmj_orders) as base
WHERE base."amount">=100

-- ==== source broken_orders
-- sourceID: broken_orders@<hammer>/fmj/fmj.malloy
-- connection: orders_pg
-- sourceEntityId: e7c07631c2d2ebcea4046c49827592d11d7ea72ec908f46fc9a1141cb34ca6ed
-- compiler key: 6b33b9597cbbc60c2f78d7212928c176fcb49849639c99061bf9455a38baf8e9
-- build SQL:
SELECT 
   base."order_id" as "order_id",
   base."amount" as "amount",
   base."region_id" as "region_id"
FROM (SELECT order_id, amount, region_id FROM public.fmj_orders) as base
 INNER JOIN public.fmj_tiers AS tiers_0
  ON base."region_id"=tiers_0."region_id"
WHERE tiers_0."tier_name"='Gold'

-- ==== source regions
-- sourceID: regions@<hammer>/fmj/fmj.malloy
-- connection: orders_pg
-- sourceEntityId: a9f7c421535895c76ee6dd6453ae18f57669d8f8d440c1f8138a5bd6a0e41ea4
-- compiler key: b6e02e5fd943d02006505f67a72a958d646e7fcc05146de2de32a353fd5bd555
-- build SQL:
SELECT 
   base."region_id" as "region_id",
   base."region_name" as "region_name"
FROM (SELECT region_id, region_name FROM public.fmj_regions) as base

-- ==== source north_orders
-- sourceID: north_orders@<hammer>/fmj/fmj.malloy
-- connection: orders_pg
-- reads: regions@<hammer>/fmj/fmj.malloy
-- sourceEntityId: 65b92e97319d6b8db8f5c460dae471b06ae876c565584e9286b8385e3d2ebb44
-- compiler key: 594558e59de79df5bcb7015b277ce532502c76f75f0eceeedb2eaa8edc9d1b1e
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region_id" as "region_id",
     base."region_name" as "region_name"
  FROM (SELECT region_id, region_name FROM public.fmj_regions) as base
)
SELECT 
   base."order_id" as "order_id",
   base."amount" as "amount",
   base."region_id" as "region_id"
FROM (SELECT order_id, amount, region_id FROM public.fmj_orders) as base
 INNER JOIN __stage0 AS regions_0
  ON base."region_id"=regions_0."region_id"
WHERE regions_0."region_name"='North'
-- build SQL with every other planned source built:
SELECT 
   base."order_id" as "order_id",
   base."amount" as "amount",
   base."region_id" as "region_id"
FROM (SELECT order_id, amount, region_id FROM public.fmj_orders) as base
 INNER JOIN built.regions AS regions_0
  ON base."region_id"=regions_0."region_id"
WHERE regions_0."region_name"='North'

-- generated files

-- ==== <hammer>/fmj/fmj.malloy.0.materialize-build.malloy
##! experimental.persistence

import { regions__mat } from 'fmj.malloy.0.materialize-level.malloy'
#(materialize) name="fmj_regions_t"
source: regions is regions__mat

source: tiers is orders_pg.table('public.fmj_tiers')

#(materialize) name="fmj_north"
source: north_orders is orders_pg.sql('SELECT order_id, amount, region_id FROM public.fmj_orders') extend {
  join_one: regions on region_id = regions.region_id
  where: regions.region_name = 'North'
}

#(materialize) name="fmj_broken"
source: broken_orders is orders_pg.sql('SELECT order_id, amount, region_id FROM public.fmj_orders') extend {
  join_one: tiers on region_id = tiers.region_id
  where: tiers.tier_name = 'Gold'
}

#(materialize) name="fmj_big"
source: big_orders is orders_pg.sql('SELECT order_id, amount, region_id FROM public.fmj_orders') extend {
  where: amount >= 100
}

-- ==== <hammer>/fmj/fmj.malloy.0.materialize-level.malloy
##! experimental.persistence
import { big_orders__mat__base is big_orders } from 'fmj.malloy'
import { broken_orders__mat__base is broken_orders } from 'fmj.malloy'
import { regions__mat__base is regions } from 'fmj.malloy'

#@ persist name="fmj_big"
source: big_orders__mat is big_orders__mat__base -> {
  select:
    order_id,
    amount,
    region_id
}

#@ persist name="fmj_broken"
source: broken_orders__mat is broken_orders__mat__base -> {
  select:
    order_id,
    amount,
    region_id
}

#@ persist name="fmj_regions_t"
source: regions__mat is regions__mat__base -> {
  select:
    region_id,
    region_name
}

-- ==== <hammer>/fmj/fmj.malloy.1.materialize-level.malloy
##! experimental.persistence
import { north_orders__mat__base is north_orders } from 'fmj.malloy.0.materialize-build.malloy'

#@ persist name="fmj_north"
source: north_orders__mat is north_orders__mat__base -> {
  select:
    order_id,
    amount,
    region_id
}

-- ==== <hammer>/fmj/fmj.malloy.materialize.malloy
##! experimental.persistence
import { big_orders__mat, broken_orders__mat, regions__mat } from 'fmj.malloy.0.materialize-level.malloy'
import { north_orders__mat } from 'fmj.malloy.1.materialize-level.malloy'
