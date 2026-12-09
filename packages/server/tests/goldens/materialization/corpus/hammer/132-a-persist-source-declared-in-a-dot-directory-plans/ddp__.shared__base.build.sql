-- hammer/132-a-persist-source-declared-in-a-dot-directory-plans/ddp/.shared/base.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- (no planned source)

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
