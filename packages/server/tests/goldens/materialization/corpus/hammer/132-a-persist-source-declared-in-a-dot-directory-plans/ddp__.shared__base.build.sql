-- hammer/132-a-persist-source-declared-in-a-dot-directory-plans/ddp/.shared/base.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source by_region
-- sourceID: by_region@<hammer>/ddp/.shared/base.malloy
-- connection: orders_pg
-- sourceEntityId: e314083fd4ef99db8901c876942383370027ce1b1110678be4aa868f9e91cfd3
-- compiler key: e314083fd4ef99db8901c876942383370027ce1b1110678be4aa868f9e91cfd3 (the sourceEntityId)
-- build SQL:
SELECT 
   base."region" as "region",
   COALESCE(SUM(base."amount"),0) as "total"
FROM public.ddp_orders as base
GROUP BY 1
ORDER BY 2 desc NULLS LAST

-- generated files

-- ==== <hammer>/ddp/.shared/base.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.ddp_orders')

                               
source: by_region is orders -> {
  group_by: region
  aggregate: total is amount.sum()
}

-- ==== <hammer>/ddp/.shared/base.malloy.materialize.malloy
##! experimental.persistence
import { by_region__mat__base is by_region } from 'base.malloy'

#@ persist name="ddp_by_region"
source: by_region__mat is by_region__mat__base
