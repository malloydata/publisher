-- hammer/136-a-reading-through-an-intermediate-applies-the-filtered-parents-filter/frpw/frpw.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source deals
-- sourceID: deals@<hammer>/frpw/frpw.malloy
-- connection: orders_pg
-- sourceEntityId: 54ca58635fb51e88db51ea97550bebd1b351c559c0f86a5ccd7df0f813683941
-- compiler key: 2485b1a18bf2d06376435e605ab6484e9e53eb88ad3e65e135be3ea92a1b37fc
-- build SQL:
SELECT 
   base."amount" as "amount",
   base."deal_id" as "deal_id",
   base."is_deleted" as "is_deleted",
   base."is_open" as "is_open"
FROM public.frpw_deals as base

-- ==== source w
-- sourceID: w@<hammer>/frpw/frpw.malloy
-- connection: orders_pg
-- reads: deals@<hammer>/frpw/frpw.malloy
-- sourceEntityId: 4d2ce8ce1ec284eebb073a76e5bef910073328990532fd46c4acd2d4e5d4d46c
-- compiler key: ad677b226dc500eab6e8a8d135cc323ac8e9313e4cae1ba3574055908a467b2f
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."deal_id" as "deal_id",
     base."is_deleted" as "is_deleted",
     base."is_open" as "is_open"
  FROM public.frpw_deals as base
)
, __stage1 AS (
  SELECT 
     base."amount" as "amount",
     base."deal_id" as "deal_id",
     base."is_deleted" as "is_deleted",
     base."is_open" as "is_open"
  FROM __stage0 as base
  WHERE COALESCE(NOT base."is_deleted",TRUE)
)
SELECT 
   COALESCE(SUM(base."amount"),0) as "total"
FROM __stage1 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."deal_id" as "deal_id",
     base."is_deleted" as "is_deleted",
     base."is_open" as "is_open"
  FROM built.deals as base
  WHERE COALESCE(NOT base."is_deleted",TRUE)
)
SELECT 
   COALESCE(SUM(base."amount"),0) as "total"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/frpw/frpw.malloy
##! experimental.persistence

source: t is orders_pg.table('public.frpw_deals')

                              
source: deals is t -> { select: * } extend {
  where: not is_deleted
}

source: deals_wide is deals -> { select: * }

                        
source: w is deals_wide -> { aggregate: total is amount.sum() }

-- ==== <hammer>/frpw/frpw.malloy.0.materialize-build.malloy
##! experimental.persistence

import { deals__mat } from 'frpw.malloy.0.materialize-level.malloy'
source: t is orders_pg.table('public.frpw_deals')

                              
source: deals is deals__mat

source: deals_wide is deals -> { select: * }

                        
source: w is deals_wide -> { aggregate: total is amount.sum() }

-- ==== <hammer>/frpw/frpw.malloy.0.materialize-level.malloy
##! experimental.persistence
import { deals__mat__base is deals } from 'frpw.malloy'

#@ persist name="frpw_deals_t"
source: deals__mat is deals__mat__base

-- ==== <hammer>/frpw/frpw.malloy.1.materialize-level.malloy
##! experimental.persistence
import { w__mat__base is w } from 'frpw.malloy.0.materialize-build.malloy'

#@ persist name="frpw_w"
source: w__mat is w__mat__base

-- ==== <hammer>/frpw/frpw.malloy.materialize.malloy
##! experimental.persistence
import { deals__mat } from 'frpw.malloy.0.materialize-level.malloy'
import { w__mat } from 'frpw.malloy.1.materialize-level.malloy'
