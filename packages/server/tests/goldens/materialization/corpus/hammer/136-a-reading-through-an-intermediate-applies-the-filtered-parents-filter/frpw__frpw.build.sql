-- hammer/136-a-reading-through-an-intermediate-applies-the-filtered-parents-filter/frpw/frpw.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source deals
-- sourceID: deals@<hammer>/frpw/frpw.malloy
-- connection: orders_pg
-- sourceEntityId: dbb8bc46b89ca703ba6be8cdef12519081e651bc516c0fe466b6c8affb69d580
-- compiler key: dbb8bc46b89ca703ba6be8cdef12519081e651bc516c0fe466b6c8affb69d580 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."deal_id" as "deal_id",
     base."is_deleted" as "is_deleted",
     base."is_open" as "is_open"
  FROM public.frpw_deals as base
)
SELECT 
   base."amount" as "amount",
   base."deal_id" as "deal_id",
   base."is_deleted" as "is_deleted",
   base."is_open" as "is_open"
FROM __stage0 as base
WHERE COALESCE(NOT base."is_deleted",TRUE)

-- ==== source w
-- sourceID: w@<hammer>/frpw/frpw.malloy
-- connection: orders_pg
-- reads: deals@<hammer>/frpw/frpw.malloy
-- sourceEntityId: a560e442709f25d42ab25b267b71f6a51179733054740568abb969c68470fc47
-- compiler key: a560e442709f25d42ab25b267b71f6a51179733054740568abb969c68470fc47 (the sourceEntityId)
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
, __stage2 AS (
  SELECT 
     base."amount" as "amount",
     base."deal_id" as "deal_id",
     base."is_deleted" as "is_deleted",
     base."is_open" as "is_open"
  FROM __stage1 as base
  WHERE COALESCE(NOT base."is_deleted",TRUE)
)
, __stage3 AS (
  SELECT 
     COALESCE(SUM(base."amount"),0) as "total"
  FROM __stage2 as base
)
SELECT 
   base."total" as "total"
FROM __stage3 as base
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
, __stage1 AS (
  SELECT 
     COALESCE(SUM(base."amount"),0) as "total"
  FROM __stage0 as base
)
SELECT 
   base."total" as "total"
FROM __stage1 as base

-- generated files

-- ==== <hammer>/frpw/frpw.malloy.0.materialize-build.malloy
##! experimental.persistence

import { deals__mat } from 'frpw.malloy.0.materialize-level.malloy'
source: t is orders_pg.table('public.frpw_deals')

#(materialize) name="frpw_deals_t"
source: deals is deals__mat extend {
  where: not is_deleted
}

source: deals_wide is deals -> { select: * }

#(materialize) name="frpw_w"
source: w is deals_wide -> { aggregate: total is amount.sum() }

-- ==== <hammer>/frpw/frpw.malloy.0.materialize-level.malloy
##! experimental.persistence
import { deals__mat__base is deals } from 'frpw.malloy'

#@ persist name="frpw_deals_t"
source: deals__mat is deals__mat__base -> {
  select:
    amount,
    deal_id,
    is_deleted,
    is_open
}

-- ==== <hammer>/frpw/frpw.malloy.1.materialize-level.malloy
##! experimental.persistence
import { w__mat__base is w } from 'frpw.malloy.0.materialize-build.malloy'

#@ persist name="frpw_w"
source: w__mat is w__mat__base -> {
  select:
    total
}

-- ==== <hammer>/frpw/frpw.malloy.materialize.malloy
##! experimental.persistence
import { deals__mat } from 'frpw.malloy.0.materialize-level.malloy'
import { w__mat } from 'frpw.malloy.1.materialize-level.malloy'
