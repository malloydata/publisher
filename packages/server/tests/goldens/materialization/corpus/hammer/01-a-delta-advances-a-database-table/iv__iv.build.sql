-- hammer/01-a-delta-advances-a-database-table/iv/iv.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source batch_totals
-- sourceID: batch_totals@<hammer>/iv/iv.malloy
-- connection: orders_pg
-- sourceEntityId: 3ddfe1d6eff9bf21a9363636057c83700dd19d6e3d63d9ba4c7c080fe3721da5
-- compiler key: 3ddfe1d6eff9bf21a9363636057c83700dd19d6e3d63d9ba4c7c080fe3721da5 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."batch" as "batch",
     COUNT(1) as "order_count",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.iv_orders as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."batch" as "batch",
   base."order_count" as "order_count",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/iv/iv.malloy.materialize.malloy
##! experimental.persistence
import { batch_totals__mat__base is batch_totals } from 'iv.malloy'

#@ persist name="iv_batches" refresh="incremental" watermark="batch"
source: batch_totals__mat is batch_totals__mat__base -> {
  select:
    batch,
    order_count,
    total_amount
}
