-- hammer/07-a-join-to-a-materialized-grant-table-serves-per-user/pvj/pvj.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source accounts
-- sourceID: accounts@<hammer>/pvj/pvj.malloy
-- connection: orders_pg
-- sourceEntityId: fd23eb961ebce416e2efbcfa822d44848635eb2003d7711ddda1abd7d4126195
-- compiler key: fd23eb961ebce416e2efbcfa822d44848635eb2003d7711ddda1abd7d4126195 (the sourceEntityId)
-- build SQL:
SELECT 
   base."account_id" as "account_id",
   base."org_id" as "org_id"
FROM (SELECT account_id, org_id FROM public.pvj_accounts) as base

-- ==== source grants
-- sourceID: grants@<hammer>/pvj/pvj.malloy
-- connection: orders_pg
-- sourceEntityId: ddb6090be76dc7348a5b30e0548f6ef2e98836a942916176c986d167b8a36055
-- compiler key: ddb6090be76dc7348a5b30e0548f6ef2e98836a942916176c986d167b8a36055 (the sourceEntityId)
-- build SQL:
SELECT 
   base."opp_id" as "opp_id",
   base."org_id" as "org_id",
   base."user_id" as "user_id"
FROM (SELECT org_id, user_id, opp_id FROM public.pvj_grants) as base

-- ==== source opps
-- sourceID: opps@<hammer>/pvj/pvj.malloy
-- connection: orders_pg
-- sourceEntityId: 74b09e2476274c68e976da42e43118968918ab2bb3316d322c27e043910d4b12
-- compiler key: 74b09e2476274c68e976da42e43118968918ab2bb3316d322c27e043910d4b12 (the sourceEntityId)
-- build SQL:
SELECT 
   base."amount" as "amount",
   base."opp_id" as "opp_id",
   base."org_id" as "org_id",
   base."restricted" as "restricted"
FROM (SELECT opp_id, org_id, restricted, amount FROM public.pvj_opps) as base

-- generated files

-- ==== <hammer>/pvj/pvj.malloy
##! experimental.persistence
##! experimental.givens

given:
  ORG_ID  :: number is 1
  USER_ID :: number is 7

source: raw_opps is orders_pg.sql('SELECT opp_id, org_id, restricted, amount FROM public.pvj_opps')
source: raw_grants is orders_pg.sql('SELECT org_id, user_id, opp_id FROM public.pvj_grants')
source: raw_accounts is orders_pg.sql('SELECT account_id, org_id FROM public.pvj_accounts')

                                
source: accounts is raw_accounts -> { select: * } extend {
  where: org_id = $ORG_ID
  measure: account_count is count()
}

                                                                              
source: grants is raw_grants -> { select: * } extend {
  where: org_id = $ORG_ID and user_id = $USER_ID
}

                            
source: opps is raw_opps -> { select: * } extend {
  where: org_id = $ORG_ID
  join_one: g is grants on opp_id = g.opp_id
  dimension: visible is restricted = 0 or g.opp_id is not null
  measure:
    visible_amount is amount.sum() { where: visible }
    hidden is count() { where: not visible }
    total_amount is amount.sum()
}

-- ==== <hammer>/pvj/pvj.malloy.0.materialize-build.malloy
##! experimental.persistence
##! experimental.givens

given:
  ORG_ID  :: number is 1
  USER_ID :: number is 7

source: raw_opps is orders_pg.sql('SELECT opp_id, org_id, restricted, amount FROM public.pvj_opps')
source: raw_grants is orders_pg.sql('SELECT org_id, user_id, opp_id FROM public.pvj_grants')
source: raw_accounts is orders_pg.sql('SELECT account_id, org_id FROM public.pvj_accounts')

                                
source: accounts is raw_accounts -> { select: * } extend {
  where: true
  measure: account_count is count()
}

                                                                              
source: grants is raw_grants -> { select: * } extend {
  where: org_id = $ORG_ID and user_id = $USER_ID
}

                            
source: opps is raw_opps -> { select: * } extend {
  where: org_id = $ORG_ID
  join_one: g is grants on opp_id = g.opp_id
  dimension: visible is restricted = 0 or g.opp_id is not null
  measure:
    visible_amount is amount.sum() { where: visible }
    hidden is count() { where: not visible }
    total_amount is amount.sum()
}

-- ==== <hammer>/pvj/pvj.malloy.0.materialize-level.malloy
##! experimental { persistence givens }
import { accounts__mat__base is accounts } from 'pvj.malloy.0.materialize-build.malloy'
import { grants__mat__base is grants } from 'pvj.malloy.1.materialize-build.malloy'
import { ORG_ID, USER_ID } from 'pvj.malloy'

#@ persist name="pvj_accounts_t"
source: accounts__mat is accounts__mat__base extend {
  where: org_id = $ORG_ID
}

#@ persist name="pvj_grants_t" freshness.fallback="live" freshness.window="1h"
source: grants__mat is grants__mat__base extend {
  where: org_id = $ORG_ID and user_id = $USER_ID
}

-- ==== <hammer>/pvj/pvj.malloy.1.materialize-build.malloy
##! experimental.persistence
##! experimental.givens

given:
  ORG_ID  :: number is 1
  USER_ID :: number is 7

source: raw_opps is orders_pg.sql('SELECT opp_id, org_id, restricted, amount FROM public.pvj_opps')
source: raw_grants is orders_pg.sql('SELECT org_id, user_id, opp_id FROM public.pvj_grants')
source: raw_accounts is orders_pg.sql('SELECT account_id, org_id FROM public.pvj_accounts')

                                
source: accounts is raw_accounts -> { select: * } extend {
  where: org_id = $ORG_ID
  measure: account_count is count()
}

                                                                              
source: grants is raw_grants -> { select: * } extend {
  where: true
}

                            
source: opps is raw_opps -> { select: * } extend {
  where: org_id = $ORG_ID
  join_one: g is grants on opp_id = g.opp_id
  dimension: visible is restricted = 0 or g.opp_id is not null
  measure:
    visible_amount is amount.sum() { where: visible }
    hidden is count() { where: not visible }
    total_amount is amount.sum()
}

-- ==== <hammer>/pvj/pvj.malloy.1.materialize-level.malloy
##! experimental { persistence givens }
import { opps__mat__base is opps } from 'pvj.malloy.2.materialize-build.malloy'
import { ORG_ID } from 'pvj.malloy'

#@ persist name="pvj_opps_t"
source: opps__mat is opps__mat__base extend {
  where: org_id = $ORG_ID
}

-- ==== <hammer>/pvj/pvj.malloy.2.materialize-build.malloy
##! experimental.persistence
##! experimental.givens

import { grants__mat } from 'pvj.malloy.0.materialize-level.malloy'
given:
  ORG_ID  :: number is 1
  USER_ID :: number is 7

source: raw_opps is orders_pg.sql('SELECT opp_id, org_id, restricted, amount FROM public.pvj_opps')
source: raw_grants is orders_pg.sql('SELECT org_id, user_id, opp_id FROM public.pvj_grants')
source: raw_accounts is orders_pg.sql('SELECT account_id, org_id FROM public.pvj_accounts')

                                
source: accounts is raw_accounts -> { select: * } extend {
  where: org_id = $ORG_ID
  measure: account_count is count()
}

                                                                              
source: grants is grants__mat

                            
source: opps is raw_opps -> { select: * } extend {
  where: true
  join_one: g is grants on opp_id = g.opp_id
  dimension: visible is restricted = 0 or g.opp_id is not null
  measure:
    visible_amount is amount.sum() { where: visible }
    hidden is count() { where: not visible }
    total_amount is amount.sum()
}

-- ==== <hammer>/pvj/pvj.malloy.materialize.malloy
##! experimental.persistence
import { accounts__mat, grants__mat } from 'pvj.malloy.0.materialize-level.malloy'
import { opps__mat } from 'pvj.malloy.1.materialize-level.malloy'
