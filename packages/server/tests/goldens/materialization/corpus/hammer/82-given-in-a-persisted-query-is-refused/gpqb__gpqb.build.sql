-- hammer/82-given-in-a-persisted-query-is-refused/gpqb/gpqb.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source outside
-- sourceID: outside@<hammer>/gpqb/gpqb.malloy
-- connection: orders_pg
-- sourceEntityId: 942f2859572fa2acb5ad81db6a9b1b5b23d38353818b53407289545b4e2fe3fc
-- compiler key: 942f2859572fa2acb5ad81db6a9b1b5b23d38353818b53407289545b4e2fe3fc (the sourceEntityId)
-- build SQL:
SELECT 
   base."amount" as "amount",
   base."org_id" as "org_id"
FROM (SELECT org_id, amount FROM public.gpq_rows) as base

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
source: outside__mat is outside__mat__base extend {
  where: org_id = $ORG_ID
}
