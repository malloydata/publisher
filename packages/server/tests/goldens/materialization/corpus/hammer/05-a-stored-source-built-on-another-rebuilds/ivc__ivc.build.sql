-- hammer/05-a-stored-source-built-on-another-rebuilds/ivc/ivc.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source batch_totals
-- sourceID: batch_totals@<hammer>/ivc/ivc.malloy
-- connection: orders_pg
-- sourceEntityId: 98a9b66e913464c7653ea2b213b70a5e0b49a6224e5820587102347c6fd459be
-- compiler key: 98a9b66e913464c7653ea2b213b70a5e0b49a6224e5820587102347c6fd459be (the sourceEntityId)
-- build SQL:
SELECT 
   base."batch" as "batch",
   COALESCE(SUM(base."amount"),0) as "total_amount"
FROM public.ivc_orders as base
GROUP BY 1
ORDER BY 2 desc NULLS LAST

-- ==== source doubled
-- sourceID: doubled@<hammer>/ivc/ivc.malloy
-- connection: orders_pg
-- reads: batch_totals@<hammer>/ivc/ivc.malloy
-- sourceEntityId: 9d7e97a0b40f210d3911745033de9529cf5282b33f3eb0f9159568015c305bdf
-- compiler key: 9d7e97a0b40f210d3911745033de9529cf5282b33f3eb0f9159568015c305bdf (the sourceEntityId)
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
   COALESCE(SUM(base."total_amount"),0)*2 as "doubled_total"
FROM __stage0 as base
GROUP BY 1
ORDER BY 2 desc NULLS LAST
-- build SQL with every other planned source built:
SELECT 
   base."batch" as "batch",
   COALESCE(SUM(base."total_amount"),0)*2 as "doubled_total"
FROM built.batch_totals as base
GROUP BY 1
ORDER BY 2 desc NULLS LAST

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

-- ==== <hammer>/ivc/ivc.malloy.0.materialize-build.malloy
##! experimental.persistence

import { batch_totals__mat } from 'ivc.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.ivc_orders')

                                                                     
source: batch_totals is batch_totals__mat

                                                                     
source: doubled is batch_totals -> {
  group_by: batch
  aggregate: doubled_total is total_amount.sum() * 2
}

-- ==== <hammer>/ivc/ivc.malloy.0.materialize-level.malloy
##! experimental.persistence
import { batch_totals__mat__base is batch_totals } from 'ivc.malloy'

#@ persist name="ivc_batches" refresh="incremental" watermark="batch"
source: batch_totals__mat is batch_totals__mat__base

-- ==== <hammer>/ivc/ivc.malloy.1.materialize-level.malloy
##! experimental.persistence
import { doubled__mat__base is doubled } from 'ivc.malloy.0.materialize-build.malloy'

#@ persist name="ivc_doubled" refresh="incremental" watermark="batch"
source: doubled__mat is doubled__mat__base

-- ==== <hammer>/ivc/ivc.malloy.materialize.malloy
##! experimental.persistence
import { batch_totals__mat } from 'ivc.malloy.0.materialize-level.malloy'
import { doubled__mat } from 'ivc.malloy.1.materialize-level.malloy'
