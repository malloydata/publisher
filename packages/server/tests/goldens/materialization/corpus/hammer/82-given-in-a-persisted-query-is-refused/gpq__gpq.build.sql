-- hammer/82-given-in-a-persisted-query-is-refused/gpq/gpq.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source inside
-- sourceID: inside@<hammer>/gpq/gpq.malloy
-- connection: orders_pg
-- sourceEntityId: d63dbb37e658d4db170091453c4eab45265ccfed2a4b74151c6bea2acb677d16
-- compiler key: d63dbb37e658d4db170091453c4eab45265ccfed2a4b74151c6bea2acb677d16 (the sourceEntityId)
-- build SQL:
SELECT 
   base."amount" as "amount",
   base."org_id" as "org_id"
FROM (SELECT org_id, amount FROM public.gpq_rows) as base
WHERE base."org_id"=1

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
source: inside__mat is inside__mat__base
