-- hammer/08-a-merge-key-must-not-match-rows-outside-the-callers-scope/xt/xt.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source order_rows
-- sourceID: order_rows@<hammer>/xt/xt.malloy
-- connection: orders_pg
-- sourceEntityId: a5362d1c70d80dd3e761f0cd761d1175187b5f2645fc76c5963d2b4202d554ba
-- compiler key: a5362d1c70d80dd3e761f0cd761d1175187b5f2645fc76c5963d2b4202d554ba (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_id" as "order_id",
   base."org_id" as "org_id",
   base."batch" as "batch",
   COALESCE(SUM(base."amount"),0) as "amount_total"
FROM public.xt_orders as base
GROUP BY 1,2,3
ORDER BY 4 desc NULLS LAST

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
source: order_rows__mat is order_rows__mat__base extend {
  where: org_id = $ORG_ID
}
