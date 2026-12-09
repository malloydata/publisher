-- hammer/82-given-in-a-persisted-query-is-refused/gpq/gpq.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source inside
-- sourceID: inside@<hammer>/gpq/gpq.malloy
-- connection: orders_pg
-- sourceEntityId: 41ff73b07efa80677be3770a265405264bd23e22a0fa100d9b4027ff6b41fd5a
-- compiler key: 41ff73b07efa80677be3770a265405264bd23e22a0fa100d9b4027ff6b41fd5a (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."org_id" as "org_id"
  FROM (SELECT org_id, amount FROM public.gpq_rows) as base
  WHERE base."org_id"=1
)
SELECT 
   base."amount" as "amount",
   base."org_id" as "org_id"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/gpq/gpq.malloy
##! experimental { persistence givens }
given: ORG_ID :: number is 1

source: raw is orders_pg.sql('SELECT org_id, amount FROM public.gpq_rows')

                            
source: inside is raw -> { where: org_id = $ORG_ID; select: * }

-- ==== <hammer>/gpq/gpq.malloy.materialize.malloy
##! experimental.persistence
import { inside__mat__base is inside } from 'gpq.malloy'

#@ persist name="gpq_inside"
source: inside__mat is inside__mat__base -> {
  select:
    amount,
    org_id
}
