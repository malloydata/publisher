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

-- ==== source x
-- sourceID: x@<hammer>/frp/frp.malloy
-- connection: orders_pg
-- reads: deals@<hammer>/frp/frp.malloy
-- sourceEntityId: 3d8dc077fef08b5bf803b6e62850241bce63a2a68cc73122917a3956acf82cd2
-- compiler key: 3d8dc077fef08b5bf803b6e62850241bce63a2a68cc73122917a3956acf82cd2 (the sourceEntityId)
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
  WHERE (COALESCE(NOT base."is_deleted",TRUE))
  AND (base."is_open")
)
SELECT 
   base."total" as "total"
FROM __stage2 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     COALESCE(SUM(base."amount"),0) as "total"
  FROM built.deals as base
  WHERE (COALESCE(NOT base."is_deleted",TRUE))
  AND (base."is_open")
)
SELECT 
   base."total" as "total"
FROM __stage0 as base

-- ==== source y
-- sourceID: y@<hammer>/frp/frp.malloy
-- connection: orders_pg
-- reads: deals@<hammer>/frp/frp.malloy
-- sourceEntityId: 35ac376970812b12e5d2ae1b75352d9900b45fdb3048eaf98d082693b4a20303
-- compiler key: 35ac376970812b12e5d2ae1b75352d9900b45fdb3048eaf98d082693b4a20303 (the sourceEntityId)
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
  WHERE COALESCE(NOT base."is_deleted",TRUE)
)
SELECT 
   base."total" as "total"
FROM __stage2 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     COALESCE(SUM(base."amount"),0) as "total"
  FROM built.deals as base
  WHERE COALESCE(NOT base."is_deleted",TRUE)
)
SELECT 
   base."total" as "total"
FROM __stage0 as base

-- ==== source z
-- sourceID: z@<hammer>/frp/frp.malloy
-- connection: orders_pg
-- reads: deals@<hammer>/frp/frp.malloy
-- sourceEntityId: bc6d1e60ceb15c36cff75aefc217b7645b48c41f2087d31528182e0b9f3a4725
-- compiler key: bc6d1e60ceb15c36cff75aefc217b7645b48c41f2087d31528182e0b9f3a4725 (the sourceEntityId)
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
     COALESCE(SUM(base."amount"),0) as "total",
     COUNT(1) as "n"
  FROM __stage1 as base
  WHERE COALESCE(NOT base."is_deleted",TRUE)
)
SELECT 
   base."total" as "total",
   base."n" as "n"
FROM __stage2 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     COALESCE(SUM(base."amount"),0) as "total",
     COUNT(1) as "n"
  FROM built.deals as base
  WHERE COALESCE(NOT base."is_deleted",TRUE)
)
SELECT 
   base."total" as "total",
   base."n" as "n"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/frp/frp.malloy.0.materialize-build.malloy
##! experimental.persistence

import { deals__mat } from 'frp.malloy.0.materialize-level.malloy'
source: t is orders_pg.table('public.frp_deals')

#(materialize) name="frp_deals_t"
source: deals is deals__mat extend {
  where: not is_deleted
}

source: pipeline_now is deals extend { where: is_open }
source: deals_alias is deals

#(materialize) name="frp_x"
source: x is pipeline_now -> { aggregate: total is amount.sum() }

#(materialize) name="frp_y"
source: y is deals_alias -> { aggregate: total is amount.sum() }

#(materialize) name="frp_z"
source: z is deals -> { aggregate: total is amount.sum(), n is count() }

-- ==== <hammer>/frp/frp.malloy.0.materialize-level.malloy
##! experimental.persistence
import { deals__mat__base is deals } from 'frp.malloy'

#@ persist name="frp_deals_t"
source: deals__mat is deals__mat__base -> {
  select:
    amount,
    deal_id,
    is_deleted,
    is_open
}

-- ==== <hammer>/frp/frp.malloy.1.materialize-build.malloy
##! experimental.persistence

import { deals__mat } from 'frp.malloy.0.materialize-level.malloy'
source: t is orders_pg.table('public.frp_deals')

#(materialize) name="frp_deals_t"
source: deals is deals__mat extend {
  where: not is_deleted
}

source: pipeline_now is deals extend { where: is_open }
source: deals_alias is deals

#(materialize) name="frp_x"
source: x is pipeline_now -> { aggregate: total is amount.sum() }

#(materialize) name="frp_y"
source: y is deals_alias -> { aggregate: total is amount.sum() }

#(materialize) name="frp_z"
source: z is deals -> { aggregate: total is amount.sum(), n is count() }

-- ==== <hammer>/frp/frp.malloy.1.materialize-level.malloy
##! experimental.persistence
import { x__mat__base is x } from 'frp.malloy.0.materialize-build.malloy'
import { y__mat__base is y } from 'frp.malloy.1.materialize-build.malloy'
import { z__mat__base is z } from 'frp.malloy.2.materialize-build.malloy'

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

-- ==== <hammer>/frp/frp.malloy.2.materialize-build.malloy
##! experimental.persistence

import { deals__mat } from 'frp.malloy.0.materialize-level.malloy'
source: t is orders_pg.table('public.frp_deals')

#(materialize) name="frp_deals_t"
source: deals is deals__mat extend {
  where: not is_deleted
}

source: pipeline_now is deals extend { where: is_open }
source: deals_alias is deals

#(materialize) name="frp_x"
source: x is pipeline_now -> { aggregate: total is amount.sum() }

#(materialize) name="frp_y"
source: y is deals_alias -> { aggregate: total is amount.sum() }

#(materialize) name="frp_z"
source: z is deals -> { aggregate: total is amount.sum(), n is count() }

-- ==== <hammer>/frp/frp.malloy.materialize.malloy
##! experimental.persistence
import { deals__mat } from 'frp.malloy.0.materialize-level.malloy'
import { x__mat, y__mat, z__mat } from 'frp.malloy.1.materialize-level.malloy'
