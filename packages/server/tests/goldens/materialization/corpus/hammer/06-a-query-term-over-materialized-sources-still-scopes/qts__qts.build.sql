-- hammer/06-a-query-term-over-materialized-sources-still-scopes/qts/qts.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source orders_all
-- sourceID: orders_all@<hammer>/qts/qts.malloy
-- connection: orders_pg
-- sourceEntityId: a48b6dd2754d64b4edd1ccc77e25fb34091051f1171a032b84175c3c3bf1f5ac
-- compiler key: 3fd9eed52bdc415ecaae90ee5f39365c4d1491b266ab4baf1e9ea7c766ec171d
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."list_id" as "list_id",
     base."order_id" as "order_id",
     base."org_id" as "org_id"
  FROM (SELECT order_id, org_id, list_id, amount FROM public.qts_orders) as base
)
SELECT 
   base."amount" as "amount",
   base."list_id" as "list_id",
   base."order_id" as "order_id",
   base."org_id" as "org_id"
FROM __stage0 as base
WHERE true

-- ==== source vis_all
-- sourceID: vis_all@<hammer>/qts/qts.malloy
-- connection: orders_pg
-- sourceEntityId: 46a15a0da2904b9709d53eea47c59a89687c9c6453ddb490adda1e5452c2cf24
-- compiler key: e55b261c07eedd2b43fac5602f1fc1da5b502c3850a90d2a96a2e57577c5828f
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."list_id" as "list_id",
     base."org_id" as "org_id",
     base."user_id" as "user_id"
  FROM (SELECT org_id, user_id, list_id FROM public.qts_visibility) as base
)
SELECT 
   base."list_id" as "list_id",
   base."org_id" as "org_id",
   base."user_id" as "user_id"
FROM __stage0 as base
WHERE true

-- generated files

-- ==== <hammer>/qts/qts.malloy.0.materialize-build.malloy
##! experimental.persistence
##! experimental.givens

given:
  ORG_ID  :: number is 1
  USER_ID :: number is 7

source: raw_orders is orders_pg.sql('SELECT order_id, org_id, list_id, amount FROM public.qts_orders')
source: raw_vis is orders_pg.sql('SELECT org_id, user_id, list_id FROM public.qts_visibility')

#(materialize) name="qts_orders_all"
source: orders_all is raw_orders -> { select: * } extend {
  where: true
}

#(materialize) name="qts_vis_all"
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

#(materialize) name="qts_orders_all"
source: orders_all is raw_orders -> { select: * } extend {
  where: org_id = $ORG_ID
}

#(materialize) name="qts_vis_all"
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
source: orders_all__mat is orders_all__mat__base -> {
  select:
    amount,
    list_id,
    order_id,
    org_id
} extend {
  where: org_id = $ORG_ID
}

#@ persist name="qts_vis_all"
source: vis_all__mat is vis_all__mat__base -> {
  select:
    list_id,
    org_id,
    user_id
} extend {
  where: org_id = $ORG_ID
}
