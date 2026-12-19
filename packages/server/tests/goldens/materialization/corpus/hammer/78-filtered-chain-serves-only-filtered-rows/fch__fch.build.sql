-- hammer/78-filtered-chain-serves-only-filtered-rows/fch/fch.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source deals
-- sourceID: deals@<hammer>/fch/fch.malloy
-- connection: orders_pg
-- sourceEntityId: 236df6a74f584bdafe1071b6d0692bc163b8b7624800d74054b385d11d24afad
-- compiler key: 0661ea6f1ff1c4b38c274b4742f96bac1ebcf1b6b2ef0dfe34c114274b6ff586
-- build SQL:
SELECT deal_id, amount, is_deleted, is_open FROM public.fch_deals

-- ==== source pipeline_now
-- sourceID: pipeline_now@<hammer>/fch/fch.malloy
-- connection: orders_pg
-- sourceEntityId: 3cf1e97a12cdd2c16a7efae6a0df2f0dd4aba0fdf914b73e31a0ac03ed725260
-- compiler key: 0661ea6f1ff1c4b38c274b4742f96bac1ebcf1b6b2ef0dfe34c114274b6ff586
-- build SQL:
SELECT deal_id, amount, is_deleted, is_open FROM public.fch_deals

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

-- ==== <hammer>/fch/fch.malloy.materialize.malloy
##! experimental.persistence
import { deals__mat__base is deals } from 'fch.malloy'
import { pipeline_now__mat__base is pipeline_now } from 'fch.malloy'

#@ persist name="fch_deals_tbl"
source: deals__mat is deals__mat__base

#@ persist name="fch_open_tbl"
source: pipeline_now__mat is pipeline_now__mat__base
