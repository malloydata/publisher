-- hammer/78-filtered-chain-serves-only-filtered-rows/fch/fch.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source deals
-- sourceID: deals@<hammer>/fch/fch.malloy
-- connection: orders_pg
-- sourceEntityId: 0661ea6f1ff1c4b38c274b4742f96bac1ebcf1b6b2ef0dfe34c114274b6ff586
-- compiler key: 0661ea6f1ff1c4b38c274b4742f96bac1ebcf1b6b2ef0dfe34c114274b6ff586 (the sourceEntityId)
-- build SQL:
SELECT deal_id, amount, is_deleted, is_open FROM public.fch_deals

-- ==== source pipeline_now
-- sourceID: pipeline_now@<hammer>/fch/fch.malloy
-- connection: orders_pg
-- reads: deals@<hammer>/fch/fch.malloy
-- sourceEntityId: 17d3f8715ee17e79b4366a5e7459f91897c5b83b84481a40a2f96f97f5858c2b
-- compiler key: 17d3f8715ee17e79b4366a5e7459f91897c5b83b84481a40a2f96f97f5858c2b (the sourceEntityId)
-- build SQL:
SELECT 
   base."deal_id" as "deal_id",
   base."amount" as "amount",
   base."is_deleted" as "is_deleted",
   base."is_open" as "is_open"
FROM (SELECT deal_id, amount, is_deleted, is_open FROM public.fch_deals) as base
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

                               
source: deals is deals__mat

                              
source: pipeline_now is deals extend {
  where: is_open
}

-- ==== <hammer>/fch/fch.malloy.0.materialize-level.malloy
##! experimental.persistence
import { deals__mat__base is deals } from 'fch.malloy'

#@ persist name="fch_deals_tbl"
source: deals__mat is deals__mat__base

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
