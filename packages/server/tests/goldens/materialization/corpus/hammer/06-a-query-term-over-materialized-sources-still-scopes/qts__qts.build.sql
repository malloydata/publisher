-- hammer/06-a-query-term-over-materialized-sources-still-scopes/qts/qts.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source orders_all
-- sourceID: orders_all@<hammer>/qts/qts.malloy
-- connection: orders_pg
-- sourceEntityId: cc23d682c888b6f522ba261b7951ef52145a1b30b3f1b532ac237c9b5bed7777
-- compiler key: cc23d682c888b6f522ba261b7951ef52145a1b30b3f1b532ac237c9b5bed7777 (the sourceEntityId)
-- build SQL:
SELECT 
   base."amount" as "amount",
   base."list_id" as "list_id",
   base."order_id" as "order_id",
   base."org_id" as "org_id"
FROM (SELECT order_id, org_id, list_id, amount FROM public.qts_orders) as base

-- ==== source vis_all
-- sourceID: vis_all@<hammer>/qts/qts.malloy
-- connection: orders_pg
-- sourceEntityId: 078aa0b9c4af42d0dbfe0de503073ec707e9dfd2ebd4b9d37772740cee5ae011
-- compiler key: 078aa0b9c4af42d0dbfe0de503073ec707e9dfd2ebd4b9d37772740cee5ae011 (the sourceEntityId)
-- build SQL:
SELECT 
   base."list_id" as "list_id",
   base."org_id" as "org_id",
   base."user_id" as "user_id"
FROM (SELECT org_id, user_id, list_id FROM public.qts_visibility) as base

-- generated files

-- ==== <hammer>/qts/qts.malloy
##! experimental.persistence
##! experimental.givens

given:
  ORG_ID  :: number is 1
  USER_ID :: number is 7

source: raw_orders is orders_pg.sql('SELECT order_id, org_id, list_id, amount FROM public.qts_orders')
source: raw_vis is orders_pg.sql('SELECT org_id, user_id, list_id FROM public.qts_visibility')

                                
source: orders_all is raw_orders -> { select: * } extend {
  where: org_id = $ORG_ID
}

                             
source: vis_all is raw_vis -> { select: * } extend {
  where: org_id = $ORG_ID
}

source: visible_orders is orders_all extend {
  join_many: vis is vis_all on vis.list_id = list_id
  where: vis.user_id = $USER_ID
}

-- ==== <hammer>/qts/qts.malloy.0.materialize-build.malloy
##! experimental.persistence
##! experimental.givens

given:
  ORG_ID  :: number is 1
  USER_ID :: number is 7

source: raw_orders is orders_pg.sql('SELECT order_id, org_id, list_id, amount FROM public.qts_orders')
source: raw_vis is orders_pg.sql('SELECT org_id, user_id, list_id FROM public.qts_visibility')

                                
source: orders_all is raw_orders -> { select: * } extend {
  where: true
}

                             
source: vis_all is raw_vis -> { select: * } extend {
  where: org_id = $ORG_ID
}

source: visible_orders is orders_all extend {
  join_many: vis is vis_all on vis.list_id = list_id
  where: vis.user_id = $USER_ID
}

-- ==== <hammer>/qts/qts.malloy.1.materialize-build.malloy
##! experimental.persistence
##! experimental.givens

given:
  ORG_ID  :: number is 1
  USER_ID :: number is 7

source: raw_orders is orders_pg.sql('SELECT order_id, org_id, list_id, amount FROM public.qts_orders')
source: raw_vis is orders_pg.sql('SELECT org_id, user_id, list_id FROM public.qts_visibility')

                                
source: orders_all is raw_orders -> { select: * } extend {
  where: org_id = $ORG_ID
}

                             
source: vis_all is raw_vis -> { select: * } extend {
  where: true
}

source: visible_orders is orders_all extend {
  join_many: vis is vis_all on vis.list_id = list_id
  where: vis.user_id = $USER_ID
}

-- ==== <hammer>/qts/qts.malloy.materialize.malloy
##! experimental { persistence givens }
import { orders_all__mat__base is orders_all } from 'qts.malloy.0.materialize-build.malloy'
import { vis_all__mat__base is vis_all } from 'qts.malloy.1.materialize-build.malloy'
import { ORG_ID } from 'qts.malloy'

#@ persist name="qts_orders_all"
source: orders_all__mat is orders_all__mat__base extend {
  where: org_id = $ORG_ID
}

#@ persist name="qts_vis_all"
source: vis_all__mat is vis_all__mat__base extend {
  where: org_id = $ORG_ID
}
