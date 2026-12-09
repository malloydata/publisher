-- hammer/105-every-reading-of-a-filtered-parent-applies-its-filter/frp/frp.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source deals
-- sourceID: deals@<hammer>/frp/frp.malloy
-- connection: orders_pg
-- sourceEntityId: 7d9bd248bc02df3974a232026d005fca3bfdaf70fc9555d7138721e710578a4c
-- compiler key: 7d9bd248bc02df3974a232026d005fca3bfdaf70fc9555d7138721e710578a4c (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."deal_id" as "deal_id",
     base."is_deleted" as "is_deleted",
     base."is_open" as "is_open"
  FROM public.frp_deals as base
)
SELECT 
   base."amount" as "amount",
   base."deal_id" as "deal_id",
   base."is_deleted" as "is_deleted",
   base."is_open" as "is_open"
FROM __stage0 as base
WHERE COALESCE(NOT base."is_deleted",TRUE)

-- ==== source w
-- sourceID: w@<hammer>/frp/frp.malloy
-- connection: orders_pg
-- sourceEntityId: cfa2b4fc62a74548e88e2f04058f7d74b0357fc2c8c4f271c4c9e9ccb54fddae
-- compiler key: cfa2b4fc62a74548e88e2f04058f7d74b0357fc2c8c4f271c4c9e9ccb54fddae (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."deal_id" as "deal_id",
     base."is_deleted" as "is_deleted",
     base."is_open" as "is_open"
  FROM public.frp_deals as base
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
     COALESCE(SUM(base."amount"),0) as "total"
  FROM __stage1 as base
)
SELECT 
   base."total" as "total"
FROM __stage2 as base

-- ==== source x
-- sourceID: x@<hammer>/frp/frp.malloy
-- connection: orders_pg
-- sourceEntityId: 56bfd8556967fc92560a7b3b6bab68bb75b39a0f715ed09a4b41c086c102fa44
-- compiler key: 56bfd8556967fc92560a7b3b6bab68bb75b39a0f715ed09a4b41c086c102fa44 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."deal_id" as "deal_id",
     base."is_deleted" as "is_deleted",
     base."is_open" as "is_open"
  FROM public.frp_deals as base
)
, __stage1 AS (
  SELECT 
     COALESCE(SUM(base."amount"),0) as "total"
  FROM __stage0 as base
  WHERE (COALESCE(NOT base."is_deleted",TRUE))
  AND (base."is_open")
)
SELECT 
   base."total" as "total"
FROM __stage1 as base

-- ==== source y
-- sourceID: y@<hammer>/frp/frp.malloy
-- connection: orders_pg
-- sourceEntityId: 1d7f72199aa61f2a4f38c88db8e5480f92c6a43245608891c1d8930ebbf38c38
-- compiler key: 1d7f72199aa61f2a4f38c88db8e5480f92c6a43245608891c1d8930ebbf38c38 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."deal_id" as "deal_id",
     base."is_deleted" as "is_deleted",
     base."is_open" as "is_open"
  FROM public.frp_deals as base
)
, __stage1 AS (
  SELECT 
     COALESCE(SUM(base."amount"),0) as "total"
  FROM __stage0 as base
  WHERE COALESCE(NOT base."is_deleted",TRUE)
)
SELECT 
   base."total" as "total"
FROM __stage1 as base

-- ==== source z
-- sourceID: z@<hammer>/frp/frp.malloy
-- connection: orders_pg
-- sourceEntityId: b3177b3c9718d37d54498323512198c38afa2c49aa79d6f4055e0dc7583ef092
-- compiler key: b3177b3c9718d37d54498323512198c38afa2c49aa79d6f4055e0dc7583ef092 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."deal_id" as "deal_id",
     base."is_deleted" as "is_deleted",
     base."is_open" as "is_open"
  FROM public.frp_deals as base
)
, __stage1 AS (
  SELECT 
     COALESCE(SUM(base."amount"),0) as "total",
     COUNT(1) as "n"
  FROM __stage0 as base
  WHERE COALESCE(NOT base."is_deleted",TRUE)
)
SELECT 
   base."total" as "total",
   base."n" as "n"
FROM __stage1 as base

-- generated files

-- ==== <hammer>/frp/frp.malloy
##! experimental.persistence

source: t is orders_pg.table('public.frp_deals')

                             
source: deals is t -> { select: * } extend {
  where: not is_deleted
}

source: pipeline_now is deals extend { where: is_open }
source: deals_alias is deals
source: deals_wide is deals -> { select: * }

                       
source: x is pipeline_now -> { aggregate: total is amount.sum() }

                       
source: y is deals_alias -> { aggregate: total is amount.sum() }

                       
source: z is deals -> { aggregate: total is amount.sum(), n is count() }

                       
source: w is deals_wide -> { aggregate: total is amount.sum() }

-- ==== <hammer>/frp/frp.malloy.materialize.malloy
##! experimental.persistence
import { deals__mat__base is deals } from 'frp.malloy'
import { w__mat__base is w } from 'frp.malloy'
import { x__mat__base is x } from 'frp.malloy'
import { y__mat__base is y } from 'frp.malloy'
import { z__mat__base is z } from 'frp.malloy'

#@ persist name="frp_deals_t"
source: deals__mat is deals__mat__base -> {
  select:
    amount,
    deal_id,
    is_deleted,
    is_open
}

#@ persist name="frp_w"
source: w__mat is w__mat__base -> {
  select:
    total
}

#@ persist name="frp_x"
source: x__mat is x__mat__base -> {
  select:
    total
}

#@ persist name="frp_y"
source: y__mat is y__mat__base -> {
  select:
    total
}

#@ persist name="frp_z"
source: z__mat is z__mat__base -> {
  select:
    total,
    n
}
