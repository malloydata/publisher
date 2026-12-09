-- hammer/82-given-in-a-persisted-query-is-refused/gpqb/gpqb.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source outside
-- sourceID: outside@<hammer>/gpqb/gpqb.malloy
-- connection: orders_pg
-- sourceEntityId: f37faa349a8bbe31d3c08c3888ba89117d0668d3a1fd9e4ef78e087d356db633
-- compiler key: f37faa349a8bbe31d3c08c3888ba89117d0668d3a1fd9e4ef78e087d356db633 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."org_id" as "org_id"
  FROM (SELECT org_id, amount FROM public.gpq_rows) as base
)
SELECT 
   base."amount" as "amount",
   base."org_id" as "org_id"
FROM __stage0 as base
WHERE true

-- generated files

-- ==== <hammer>/gpqb/gpqb.malloy
##! experimental { persistence givens }
given: ORG_ID :: number is 1

source: raw is orders_pg.sql('SELECT org_id, amount FROM public.gpq_rows')

                              
source: outside is raw -> { select: * } extend { where: org_id = $ORG_ID }

-- ==== <hammer>/gpqb/gpqb.malloy.0.materialize-build.malloy
##! experimental { persistence givens }
given: ORG_ID :: number is 1

source: raw is orders_pg.sql('SELECT org_id, amount FROM public.gpq_rows')

                              
source: outside is raw -> { select: * } extend { where: true }

-- ==== <hammer>/gpqb/gpqb.malloy.materialize.malloy
##! experimental { persistence givens }
import { outside__mat__base is outside } from 'gpqb.malloy.0.materialize-build.malloy'
import { ORG_ID } from 'gpqb.malloy'

#@ persist name="gpqb_outside"
source: outside__mat is outside__mat__base -> {
  select:
    amount,
    org_id
} extend {
  where: org_id = $ORG_ID
}
