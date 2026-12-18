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
-- reads: batch_totals@<hammer>/ivc/ivc.malloy
-- sourceEntityId: f98411f4e85d956d98e6e6e18241bfc34db4f16ac14406638a783d971bbdec70
-- compiler key: f98411f4e85d956d98e6e6e18241bfc34db4f16ac14406638a783d971bbdec70 (the sourceEntityId)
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
     base."total_amount" as "total_amount"
  FROM __stage0 as base
)
, __stage2 AS (
  SELECT 
     base."batch" as "batch",
     COALESCE(SUM(base."total_amount"),0)*2 as "doubled_total"
  FROM __stage1 as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."batch" as "batch",
   base."doubled_total" as "doubled_total"
FROM __stage2 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     base."batch" as "batch",
     COALESCE(SUM(base."total_amount"),0)*2 as "doubled_total"
  FROM built.batch_totals as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."batch" as "batch",
   base."doubled_total" as "doubled_total"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/ivc/ivc.malloy.0.materialize-build.malloy
##! experimental.persistence

import { batch_totals__mat } from 'ivc.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.ivc_orders')

#(materialize) name="ivc_batches" refresh="incremental" watermark="batch"
source: batch_totals is batch_totals__mat

#(materialize) name="ivc_doubled" refresh="incremental" watermark="batch"
source: doubled is batch_totals -> {
  group_by: batch
  aggregate: doubled_total is total_amount.sum() * 2
}

-- ==== <hammer>/ivc/ivc.malloy.0.materialize-level.malloy
##! experimental.persistence
import { batch_totals__mat__base is batch_totals } from 'ivc.malloy'

#@ persist name="ivc_batches" refresh="incremental" watermark="batch"
source: batch_totals__mat is batch_totals__mat__base -> {
  select:
    batch,
    total_amount
}

-- ==== <hammer>/ivc/ivc.malloy.1.materialize-level.malloy
##! experimental.persistence
import { doubled__mat__base is doubled } from 'ivc.malloy.0.materialize-build.malloy'

#@ persist name="ivc_doubled" refresh="incremental" watermark="batch"
source: doubled__mat is doubled__mat__base -> {
  select:
    batch,
    doubled_total
}

-- ==== <hammer>/ivc/ivc.malloy.materialize.malloy
##! experimental.persistence
import { batch_totals__mat } from 'ivc.malloy.0.materialize-level.malloy'
import { doubled__mat } from 'ivc.malloy.1.materialize-level.malloy'
