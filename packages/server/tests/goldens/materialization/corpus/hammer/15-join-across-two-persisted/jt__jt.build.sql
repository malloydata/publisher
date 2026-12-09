-- hammer/15-join-across-two-persisted/jt/jt.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source orders
-- sourceID: orders@<hammer>/jt/jt.malloy
-- connection: orders_pg
-- sourceEntityId: dba3e33403180c698b0572df78bb1bd1b671a89a9065f6495df15813ad4b9a57
-- compiler key: dba3e33403180c698b0572df78bb1bd1b671a89a9065f6495df15813ad4b9a57 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_id" as "order_id",
     base."amount" as "amount",
     base."region_id" as "region_id"
  FROM public.jt_orders as base
  GROUP BY 1,2,3
  ORDER BY 1 asc NULLS LAST
)
SELECT 
   base."order_id" as "order_id",
   base."amount" as "amount",
   base."region_id" as "region_id"
FROM __stage0 as base

-- ==== source regions
-- sourceID: regions@<hammer>/jt/jt.malloy
-- connection: orders_pg
-- sourceEntityId: 1a86ed704c023e3e1689b74d3eea88156607495adf3be97bdb255b124f382f14
-- compiler key: 1a86ed704c023e3e1689b74d3eea88156607495adf3be97bdb255b124f382f14 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region_id" as "region_id",
     base."region_name" as "region_name"
  FROM public.jt_regions as base
  GROUP BY 1,2
  ORDER BY 1 asc NULLS LAST
)
SELECT 
   base."region_id" as "region_id",
   base."region_name" as "region_name"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/jt/jt.malloy
##! experimental.persistence

                              
source: regions is orders_pg.table('public.jt_regions') -> {
  group_by: region_id, region_name
}

                             
source: orders is orders_pg.table('public.jt_orders') -> {
  group_by: order_id, amount, region_id
} extend {
  join_one: regions on region_id = regions.region_id
}

-- ==== <hammer>/jt/jt.malloy.materialize.malloy
##! experimental.persistence
import { orders__mat__base is orders } from 'jt.malloy'
import { regions__mat__base is regions } from 'jt.malloy'

#@ persist name="jt_orders_t"
source: orders__mat is orders__mat__base -> {
  select:
    order_id,
    amount,
    region_id
}

#@ persist name="jt_regions_t"
source: regions__mat is regions__mat__base -> {
  select:
    region_id,
    region_name
}
