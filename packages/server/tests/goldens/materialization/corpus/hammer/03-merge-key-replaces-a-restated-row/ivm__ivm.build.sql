-- hammer/03-merge-key-replaces-a-restated-row/ivm/ivm.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source order_rows
-- sourceID: order_rows@<hammer>/ivm/ivm.malloy
-- connection: orders_pg
-- sourceEntityId: 10ee7749efd901a464596f5535e4c16b0adf3c9611bd3b876bc297eafad87769
-- compiler key: 10ee7749efd901a464596f5535e4c16b0adf3c9611bd3b876bc297eafad87769 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_id" as "order_id",
     base."batch" as "batch",
     COALESCE(SUM(base."amount"),0) as "amount_total"
  FROM public.ivm_orders as base
  GROUP BY 1,2
  ORDER BY 3 desc NULLS LAST
)
SELECT 
   base."order_id" as "order_id",
   base."batch" as "batch",
   base."amount_total" as "amount_total"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/ivm/ivm.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.ivm_orders')

                                                                                       
source: order_rows is orders -> {
  group_by: order_id, batch
  aggregate: amount_total is amount.sum()
}

-- ==== <hammer>/ivm/ivm.malloy.materialize.malloy
##! experimental.persistence
import { order_rows__mat__base is order_rows } from 'ivm.malloy'

#@ persist name="ivm_rows" refresh="incremental" watermark="batch" merge_key=["order_id"]
source: order_rows__mat is order_rows__mat__base -> {
  select:
    order_id,
    batch,
    amount_total
}
