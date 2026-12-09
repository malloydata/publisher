-- hammer/84-a-wrapper-over-a-materialized-fact-serves-from-it/wmf/wmf.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source _orders_fact
-- sourceID: _orders_fact@<hammer>/wmf/wmf.malloy
-- connection: orders_pg
-- sourceEntityId: 8b630499659efdab15567105ff8bb72fb50a39bfc43a4cd74aadbc9735fcb995
-- compiler key: 8b630499659efdab15567105ff8bb72fb50a39bfc43a4cd74aadbc9735fcb995 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."order_id" as "order_id",
     base."org_id" as "org_id",
     base."region_id" as "region_id"
  FROM (SELECT order_id, org_id, region_id, amount FROM public.wmf_orders) as base
)
SELECT 
   base."amount" as "amount",
   base."order_id" as "order_id",
   base."org_id" as "org_id",
   base."region_id" as "region_id"
FROM __stage0 as base
WHERE true

-- generated files

-- ==== <hammer>/wmf/wmf.malloy
##! experimental.persistence
##! experimental.givens

given:
  ORG_ID :: number is 1

source: raw is orders_pg.sql('SELECT order_id, org_id, region_id, amount FROM public.wmf_orders')
source: regions is orders_pg.sql('SELECT region_id, region FROM public.wmf_regions')

                                 
source: _orders_fact is raw -> { select: * } extend {
  where: org_id = $ORG_ID
  join_one: fr is regions on region_id = fr.region_id
  measure: total is amount.sum()
  view: by_org is { group_by: org_id; aggregate: total }
}

source: orders is _orders_fact -> { select: * } extend {
  measure: order_count is count()
}

source: totals is _orders_fact -> { group_by: org_id; aggregate: total }

source: orders_by_region is _orders_fact -> { select: * } extend {
  join_one: r is regions on region_id = r.region_id
}

source: by_fact_region is _orders_fact -> { group_by: fr.region; aggregate: total }

-- ==== <hammer>/wmf/wmf.malloy.0.materialize-build.malloy
##! experimental.persistence
##! experimental.givens

given:
  ORG_ID :: number is 1

source: raw is orders_pg.sql('SELECT order_id, org_id, region_id, amount FROM public.wmf_orders')
source: regions is orders_pg.sql('SELECT region_id, region FROM public.wmf_regions')

                                 
source: _orders_fact is raw -> { select: * } extend {
  where: true
  join_one: fr is regions on region_id = fr.region_id
  measure: total is amount.sum()
  view: by_org is { group_by: org_id; aggregate: total }
}

source: orders is _orders_fact -> { select: * } extend {
  measure: order_count is count()
}

source: totals is _orders_fact -> { group_by: org_id; aggregate: total }

source: orders_by_region is _orders_fact -> { select: * } extend {
  join_one: r is regions on region_id = r.region_id
}

source: by_fact_region is _orders_fact -> { group_by: fr.region; aggregate: total }

-- ==== <hammer>/wmf/wmf.malloy.materialize.malloy
##! experimental { persistence givens }
import { _orders_fact__mat__base is _orders_fact } from 'wmf.malloy.0.materialize-build.malloy'
import { ORG_ID } from 'wmf.malloy'

#@ persist name="wmf_orders_fact"
source: _orders_fact__mat is _orders_fact__mat__base -> {
  select:
    amount,
    order_id,
    org_id,
    region_id
} extend {
  where: org_id = $ORG_ID
}
