-- hammer/105-every-reading-of-a-filtered-parent-applies-its-filter/frp/frp.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source deals
-- sourceID: deals@<hammer>/frp/frp.malloy
-- connection: orders_pg
-- sourceEntityId: 9dce68668f4c9afdd11326365c251098976f35118dcac86137845d120b1606eb
-- compiler key: 9dce68668f4c9afdd11326365c251098976f35118dcac86137845d120b1606eb (the sourceEntityId)
-- build SQL:
SELECT 
   base."amount" as "amount",
   base."deal_id" as "deal_id",
   base."is_deleted" as "is_deleted",
   base."is_open" as "is_open"
FROM public.frp_deals as base

-- ==== source w
-- sourceID: w@<hammer>/frp/frp.malloy
-- connection: orders_pg
-- sourceEntityId: cf4461896a5a940f45f0c599155081dacaa0ffd03f1f54e78e9b2c8d7548daa2
-- compiler key: cf4461896a5a940f45f0c599155081dacaa0ffd03f1f54e78e9b2c8d7548daa2 (the sourceEntityId)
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
SELECT 
   COALESCE(SUM(base."amount"),0) as "total"
FROM __stage1 as base

-- ==== source x
-- sourceID: x@<hammer>/frp/frp.malloy
-- connection: orders_pg
-- reads: deals@<hammer>/frp/frp.malloy
-- sourceEntityId: 83831f3a9aa8a6acd61b001f72557a76b91abf07a388b09cfb13f139d4188f7d
-- compiler key: 83831f3a9aa8a6acd61b001f72557a76b91abf07a388b09cfb13f139d4188f7d (the sourceEntityId)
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
   COALESCE(SUM(base."amount"),0) as "total"
FROM __stage0 as base
WHERE (COALESCE(NOT base."is_deleted",TRUE))
AND (base."is_open")
-- build SQL with every other planned source built:
SELECT 
   COALESCE(SUM(base."amount"),0) as "total"
FROM built.deals as base
WHERE (COALESCE(NOT base."is_deleted",TRUE))
AND (base."is_open")

-- ==== source y
-- sourceID: y@<hammer>/frp/frp.malloy
-- connection: orders_pg
-- sourceEntityId: d256b2d677d1669f14fabbc68e182911b847491cc66693b57dc1ea147546bd71
-- compiler key: d256b2d677d1669f14fabbc68e182911b847491cc66693b57dc1ea147546bd71 (the sourceEntityId)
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
   COALESCE(SUM(base."amount"),0) as "total"
FROM __stage0 as base
WHERE COALESCE(NOT base."is_deleted",TRUE)
-- build SQL with every other planned source built:
SELECT 
   COALESCE(SUM(base."amount"),0) as "total"
FROM built.deals as base
WHERE COALESCE(NOT base."is_deleted",TRUE)

-- ==== source z
-- sourceID: z@<hammer>/frp/frp.malloy
-- connection: orders_pg
-- reads: deals@<hammer>/frp/frp.malloy
-- sourceEntityId: 7fb062ba34fdf1e0f477bf692648688cde2a49d50e1465ea3cb238400364d387
-- compiler key: 7fb062ba34fdf1e0f477bf692648688cde2a49d50e1465ea3cb238400364d387 (the sourceEntityId)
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
   COALESCE(SUM(base."amount"),0) as "total",
   COUNT(1) as "n"
FROM __stage0 as base
WHERE COALESCE(NOT base."is_deleted",TRUE)
-- build SQL with every other planned source built:
SELECT 
   COALESCE(SUM(base."amount"),0) as "total",
   COUNT(1) as "n"
FROM built.deals as base
WHERE COALESCE(NOT base."is_deleted",TRUE)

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

-- ==== <hammer>/frp/frp.malloy.0.materialize-build.malloy
##! experimental.persistence

import { deals__mat } from 'frp.malloy.0.materialize-level.malloy'
source: t is orders_pg.table('public.frp_deals')

                             
source: deals is deals__mat

source: pipeline_now is deals extend { where: is_open }
source: deals_alias is deals
source: deals_wide is deals -> { select: * }

                       
source: x is pipeline_now -> { aggregate: total is amount.sum() }

                       
source: y is deals_alias -> { aggregate: total is amount.sum() }

                       
source: z is deals -> { aggregate: total is amount.sum(), n is count() }

                       
source: w is deals_wide -> { aggregate: total is amount.sum() }

-- ==== <hammer>/frp/frp.malloy.0.materialize-level.malloy
##! experimental.persistence
import { deals__mat__base is deals } from 'frp.malloy'
import { w__mat__base is w } from 'frp.malloy'

#@ persist name="frp_deals_t"
source: deals__mat is deals__mat__base

#@ persist name="frp_w"
source: w__mat is w__mat__base

-- ==== <hammer>/frp/frp.malloy.1.materialize-build.malloy
##! experimental.persistence

import { deals__mat } from 'frp.malloy.0.materialize-level.malloy'
source: t is orders_pg.table('public.frp_deals')

                             
source: deals is deals__mat

source: pipeline_now is deals extend { where: is_open }
source: deals_alias is deals
source: deals_wide is deals -> { select: * }

                       
source: x is pipeline_now -> { aggregate: total is amount.sum() }

                       
source: y is deals_alias -> { aggregate: total is amount.sum() }

                       
source: z is deals -> { aggregate: total is amount.sum(), n is count() }

                       
source: w is deals_wide -> { aggregate: total is amount.sum() }

-- ==== <hammer>/frp/frp.malloy.1.materialize-level.malloy
##! experimental.persistence
import { x__mat__base is x } from 'frp.malloy.0.materialize-build.malloy'
import { y__mat__base is y } from 'frp.malloy.1.materialize-build.malloy'
import { z__mat__base is z } from 'frp.malloy.2.materialize-build.malloy'

#@ persist name="frp_x"
source: x__mat is x__mat__base

#@ persist name="frp_y"
source: y__mat is y__mat__base

#@ persist name="frp_z"
source: z__mat is z__mat__base

-- ==== <hammer>/frp/frp.malloy.2.materialize-build.malloy
##! experimental.persistence

import { deals__mat } from 'frp.malloy.0.materialize-level.malloy'
source: t is orders_pg.table('public.frp_deals')

                             
source: deals is deals__mat

source: pipeline_now is deals extend { where: is_open }
source: deals_alias is deals
source: deals_wide is deals -> { select: * }

                       
source: x is pipeline_now -> { aggregate: total is amount.sum() }

                       
source: y is deals_alias -> { aggregate: total is amount.sum() }

                       
source: z is deals -> { aggregate: total is amount.sum(), n is count() }

                       
source: w is deals_wide -> { aggregate: total is amount.sum() }

-- ==== <hammer>/frp/frp.malloy.materialize.malloy
##! experimental.persistence
import { deals__mat, w__mat } from 'frp.malloy.0.materialize-level.malloy'
import { x__mat, y__mat, z__mat } from 'frp.malloy.1.materialize-level.malloy'
