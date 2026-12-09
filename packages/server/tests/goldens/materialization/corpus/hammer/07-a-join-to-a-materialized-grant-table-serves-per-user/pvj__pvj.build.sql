-- hammer/07-a-join-to-a-materialized-grant-table-serves-per-user/pvj/pvj.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source accounts
-- sourceID: accounts@<hammer>/pvj/pvj.malloy
-- connection: orders_pg
-- sourceEntityId: 4211db17504e5b14d7fbfdfba29f1e4da4e0e854f2962d8274368e8640e4af99
-- compiler key: 4211db17504e5b14d7fbfdfba29f1e4da4e0e854f2962d8274368e8640e4af99 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."account_id" as "account_id",
     base."org_id" as "org_id"
  FROM (SELECT account_id, org_id FROM public.pvj_accounts) as base
)
SELECT 
   base."account_id" as "account_id",
   base."org_id" as "org_id"
FROM __stage0 as base
WHERE true

-- ==== source grants
-- sourceID: grants@<hammer>/pvj/pvj.malloy
-- connection: orders_pg
-- sourceEntityId: 6abbca9b5110adb4c49ca0367744212f4a67cf0ce19414a17e650fc3029d6165
-- compiler key: 6abbca9b5110adb4c49ca0367744212f4a67cf0ce19414a17e650fc3029d6165 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."opp_id" as "opp_id",
     base."org_id" as "org_id",
     base."user_id" as "user_id"
  FROM (SELECT org_id, user_id, opp_id FROM public.pvj_grants) as base
)
SELECT 
   base."opp_id" as "opp_id",
   base."org_id" as "org_id",
   base."user_id" as "user_id"
FROM __stage0 as base
WHERE true

-- ==== source opps
-- sourceID: opps@<hammer>/pvj/pvj.malloy
-- connection: orders_pg
-- sourceEntityId: 1bd79428d3732c35d10fa0632ae77e305aeb39938ffac31614ef373c47d25915
-- compiler key: 1bd79428d3732c35d10fa0632ae77e305aeb39938ffac31614ef373c47d25915 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."opp_id" as "opp_id",
     base."org_id" as "org_id",
     base."restricted" as "restricted"
  FROM (SELECT opp_id, org_id, restricted, amount FROM public.pvj_opps) as base
)
SELECT 
   base."amount" as "amount",
   base."opp_id" as "opp_id",
   base."org_id" as "org_id",
   base."restricted" as "restricted"
FROM __stage0 as base
WHERE true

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

-- ==== <hammer>/pvj/pvj.malloy.2.materialize-build.malloy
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
  where: true
  join_one: g is grants on opp_id = g.opp_id
  dimension: visible is restricted = 0 or g.opp_id is not null
  measure:
    visible_amount is amount.sum() { where: visible }
    hidden is count() { where: not visible }
    total_amount is amount.sum()
}

-- ==== <hammer>/pvj/pvj.malloy.materialize.malloy
##! experimental { persistence givens }
import { accounts__mat__base is accounts } from 'pvj.malloy.0.materialize-build.malloy'
import { grants__mat__base is grants } from 'pvj.malloy.1.materialize-build.malloy'
import { opps__mat__base is opps } from 'pvj.malloy.2.materialize-build.malloy'
import { ORG_ID, USER_ID } from 'pvj.malloy'

#@ persist name="pvj_accounts_t"
source: accounts__mat is accounts__mat__base -> {
  select:
    account_id,
    org_id
} extend {
  where: org_id = $ORG_ID
}

#@ persist name="pvj_grants_t"
source: grants__mat is grants__mat__base -> {
  select:
    opp_id,
    org_id,
    user_id
} extend {
  where: org_id = $ORG_ID and user_id = $USER_ID
}

#@ persist name="pvj_opps_t"
source: opps__mat is opps__mat__base -> {
  select:
    amount,
    opp_id,
    org_id,
    restricted
} extend {
  where: org_id = $ORG_ID
}
