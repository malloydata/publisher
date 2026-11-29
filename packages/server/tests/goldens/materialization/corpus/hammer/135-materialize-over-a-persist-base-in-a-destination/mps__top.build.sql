-- hammer/135-materialize-over-a-persist-base-in-a-destination/mps/top.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source all_orders
-- sourceID: all_orders@<hammer>/mps/base.malloy
-- connection: orders_pg
-- sourceEntityId: 66bb32846e5d71c65d11631aabd91ae23c355c9229c56815daa25ad5f4434499
-- compiler key: 66bb32846e5d71c65d11631aabd91ae23c355c9229c56815daa25ad5f4434499 (the sourceEntityId)
-- build SQL:
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM public.mps_orders as base

-- ==== source east
-- sourceID: east@<hammer>/mps/base.malloy
-- connection: orders_pg
-- reads: all_orders@<hammer>/mps/base.malloy
-- sourceEntityId: bbdedb470d80016ab690db7e3f536265be0eb38ae98352882365c17e4b532c61
-- compiler key: bbdedb470d80016ab690db7e3f536265be0eb38ae98352882365c17e4b532c61 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."order_date" as "order_date",
     base."order_id" as "order_id",
     base."region" as "region"
  FROM public.mps_orders as base
)
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM __stage0 as base
WHERE base."region"='east'
-- build SQL with every other planned source built:
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM built.all_orders as base
WHERE base."region"='east'

-- ==== source west
-- sourceID: west@<hammer>/mps/top.malloy
-- connection: orders_pg
-- reads: all_orders@<hammer>/mps/base.malloy
-- sourceEntityId: ae155ab5524455cff799177b5329ba42220772689dd8e5849126ffe041484d60
-- compiler key: ae155ab5524455cff799177b5329ba42220772689dd8e5849126ffe041484d60 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."order_date" as "order_date",
     base."order_id" as "order_id",
     base."region" as "region"
  FROM public.mps_orders as base
)
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM __stage0 as base
WHERE base."region"='west'
-- build SQL with every other planned source built:
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM built.all_orders as base
WHERE base."region"='west'

-- generated files

-- ==== <hammer>/mps/base.malloy
##! experimental.persistence
##! experimental.persistence

source: orders is orders_pg.table('public.mps_orders')

                                      
source: all_orders is orders -> { select: * }

#(materialize) name="mps_east" storage=lake
source: east is all_orders extend { where: region = 'east' }

#@ persist name="mps_all" storage=lake
source: all_orders__persist is all_orders

-- ==== <hammer>/mps/base.malloy.materialize.malloy
##! experimental.persistence
import { east__mat__base is east } from 'base.malloy'

#@ persist name="mps_east" storage="lake"
source: east__mat is east__mat__base -> {
  select:
    amount,
    order_date,
    order_id,
    region
}

-- ==== <hammer>/mps/top.malloy.materialize.malloy
##! experimental.persistence
import { west__mat__base is west } from 'top.malloy'

#@ persist name="mps_west" storage="lake"
source: west__mat is west__mat__base -> {
  select:
    amount,
    order_date,
    order_id,
    region
}
