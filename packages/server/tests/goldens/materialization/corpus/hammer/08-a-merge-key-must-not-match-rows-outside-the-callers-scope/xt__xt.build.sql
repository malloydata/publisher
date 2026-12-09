-- hammer/08-a-merge-key-must-not-match-rows-outside-the-callers-scope/xt/xt.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source order_rows
-- sourceID: order_rows@<hammer>/xt/xt.malloy
-- connection: orders_pg
-- sourceEntityId: 36499a73f62f8045f45662f42ded71a58933cf709602fd13bfeea1eb66147b7e
-- compiler key: 36499a73f62f8045f45662f42ded71a58933cf709602fd13bfeea1eb66147b7e (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_id" as "order_id",
     base."org_id" as "org_id",
     base."batch" as "batch",
     COALESCE(SUM(base."amount"),0) as "amount_total"
  FROM public.xt_orders as base
  GROUP BY 1,2,3
  ORDER BY 4 desc NULLS LAST
)
SELECT 
   base."order_id" as "order_id",
   base."org_id" as "org_id",
   base."batch" as "batch",
   base."amount_total" as "amount_total"
FROM __stage0 as base
WHERE true

-- generated files

-- ==== <hammer>/xt/xt.malloy
##! experimental.persistence
##! experimental.givens

given: ORG_ID :: number is 1

source: orders is orders_pg.table('public.xt_orders')

                                                                                      
source: order_rows is orders -> {
  group_by: order_id, org_id, batch
  aggregate: amount_total is amount.sum()
} extend {
  where: org_id = $ORG_ID
}

-- ==== <hammer>/xt/xt.malloy.0.materialize-build.malloy
##! experimental.persistence
##! experimental.givens

given: ORG_ID :: number is 1

source: orders is orders_pg.table('public.xt_orders')

                                                                                      
source: order_rows is orders -> {
  group_by: order_id, org_id, batch
  aggregate: amount_total is amount.sum()
} extend {
  where: true
}

-- ==== <hammer>/xt/xt.malloy.materialize.malloy
##! experimental { persistence givens }
import { order_rows__mat__base is order_rows } from 'xt.malloy.0.materialize-build.malloy'
import { ORG_ID } from 'xt.malloy'

#@ persist name="xt_rows" refresh="incremental" watermark="batch" merge_key=["order_id"]
source: order_rows__mat is order_rows__mat__base -> {
  select:
    order_id,
    org_id,
    batch,
    amount_total
} extend {
  where: org_id = $ORG_ID
}
