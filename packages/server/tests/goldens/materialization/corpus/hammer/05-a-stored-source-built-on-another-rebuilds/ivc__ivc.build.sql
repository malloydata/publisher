-- hammer/05-a-stored-source-built-on-another-rebuilds/ivc/ivc.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source batch_totals
-- sourceID: batch_totals@<hammer>/ivc/ivc.malloy
-- connection: orders_pg
-- sourceEntityId: db06829e2020984518975c45e7d86b59e69b6f6291ba03f2301cb5bf65249165
-- compiler key: db06829e2020984518975c45e7d86b59e69b6f6291ba03f2301cb5bf65249165 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."batch" as "batch",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.ivc_orders as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."batch" as "batch",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source doubled
-- sourceID: doubled@<hammer>/ivc/ivc.malloy
-- connection: orders_pg
-- sourceEntityId: 689fa5c07129388316ed737453cc3e3d14428eefb57699fbdf4ff983eefcba02
-- compiler key: 689fa5c07129388316ed737453cc3e3d14428eefb57699fbdf4ff983eefcba02 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."batch" as "batch",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.ivc_orders as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."batch" as "batch",
     COALESCE(SUM(base."total_amount"),0)*2 as "doubled_total"
  FROM __stage0 as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."batch" as "batch",
   base."doubled_total" as "doubled_total"
FROM __stage1 as base

-- generated files

-- ==== <hammer>/ivc/ivc.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.ivc_orders')

                                                                     
source: batch_totals is orders -> {
  group_by: batch
  aggregate: total_amount is amount.sum()
}

                                                                     
source: doubled is batch_totals -> {
  group_by: batch
  aggregate: doubled_total is total_amount.sum() * 2
}

-- ==== <hammer>/ivc/ivc.malloy.materialize.malloy
##! experimental.persistence
import { batch_totals__mat__base is batch_totals } from 'ivc.malloy'
import { doubled__mat__base is doubled } from 'ivc.malloy'

#@ persist name="ivc_batches" refresh="incremental" watermark="batch"
source: batch_totals__mat is batch_totals__mat__base -> {
  select:
    batch,
    total_amount
}

#@ persist name="ivc_doubled" refresh="incremental" watermark="batch"
source: doubled__mat is doubled__mat__base -> {
  select:
    batch,
    doubled_total
}
