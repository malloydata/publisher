-- hammer/78-filtered-chain-serves-only-filtered-rows/fch/fch.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source deals
-- sourceID: deals@<hammer>/fch/fch.malloy
-- connection: orders_pg
-- sourceEntityId: 947b6d6ec8cbd35fdd33d464ffd75a70f140404cf88c0b84af987d37656a2682
-- compiler key: 947b6d6ec8cbd35fdd33d464ffd75a70f140404cf88c0b84af987d37656a2682 (the sourceEntityId)
-- build SQL:
SELECT 
   base."deal_id" as "deal_id",
   base."amount" as "amount",
   base."is_deleted" as "is_deleted",
   base."is_open" as "is_open"
FROM (SELECT deal_id, amount, is_deleted, is_open FROM public.fch_deals) as base
WHERE COALESCE(NOT base."is_deleted",TRUE)

-- ==== source pipeline_now
-- sourceID: pipeline_now@<hammer>/fch/fch.malloy
-- connection: orders_pg
-- reads: deals@<hammer>/fch/fch.malloy
-- sourceEntityId: 2d371a3aa9373b0c8a72e2e37da99e41fe54e96f2139ec91821674036708fe50
-- compiler key: 2d371a3aa9373b0c8a72e2e37da99e41fe54e96f2139ec91821674036708fe50 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."deal_id" as "deal_id",
     base."amount" as "amount",
     base."is_deleted" as "is_deleted",
     base."is_open" as "is_open"
  FROM (SELECT deal_id, amount, is_deleted, is_open FROM public.fch_deals) as base
  WHERE COALESCE(NOT base."is_deleted",TRUE)
)
SELECT 
   base."deal_id" as "deal_id",
   base."amount" as "amount",
   base."is_deleted" as "is_deleted",
   base."is_open" as "is_open"
FROM __stage0 as base
WHERE (COALESCE(NOT base."is_deleted",TRUE))
AND (base."is_open")
-- build SQL with every other planned source built:
SELECT 
   base."deal_id" as "deal_id",
   base."amount" as "amount",
   base."is_deleted" as "is_deleted",
   base."is_open" as "is_open"
FROM built.deals as base
WHERE (COALESCE(NOT base."is_deleted",TRUE))
AND (base."is_open")

-- generated files

-- ==== <hammer>/fch/fch.malloy
##! experimental.persistence

source: all_deals is orders_pg.sql('SELECT deal_id, amount, is_deleted, is_open FROM public.fch_deals')

                               
source: deals is all_deals extend {
  where: not is_deleted
}

                              
source: pipeline_now is deals extend {
  where: is_open
}

-- ==== <hammer>/fch/fch.malloy.0.materialize-build.malloy
##! experimental.persistence

import { deals__mat } from 'fch.malloy.0.materialize-level.malloy'
source: all_deals is orders_pg.sql('SELECT deal_id, amount, is_deleted, is_open FROM public.fch_deals')

                               
source: deals is deals__mat extend {
  where: not is_deleted
}

                              
source: pipeline_now is deals extend {
  where: is_open
}

-- ==== <hammer>/fch/fch.malloy.0.materialize-level.malloy
##! experimental.persistence
import { deals__mat__base is deals } from 'fch.malloy'

#@ persist name="fch_deals_tbl"
source: deals__mat is deals__mat__base -> {
  select:
    deal_id,
    amount,
    is_deleted,
    is_open
}

-- ==== <hammer>/fch/fch.malloy.1.materialize-level.malloy
##! experimental.persistence
import { pipeline_now__mat__base is pipeline_now } from 'fch.malloy.0.materialize-build.malloy'

#@ persist name="fch_open_tbl"
source: pipeline_now__mat is pipeline_now__mat__base -> {
  select:
    deal_id,
    amount,
    is_deleted,
    is_open
}

-- ==== <hammer>/fch/fch.malloy.materialize.malloy
##! experimental.persistence
import { deals__mat } from 'fch.malloy.0.materialize-level.malloy'
import { pipeline_now__mat } from 'fch.malloy.1.materialize-level.malloy'
