-- hammer/08-a-run-records-its-control-fields-as-columns/v1r/v1r.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source totals
-- sourceID: totals@<hammer>/v1r/v1r.malloy
-- connection: orders_pg
-- sourceEntityId: a7384ce325a9dee91415a382bc56f636eb74c5dbb71d8f894aab2edaf99e5258
-- compiler key: a7384ce325a9dee91415a382bc56f636eb74c5dbb71d8f894aab2edaf99e5258 (the sourceEntityId)
-- build SQL:
SELECT 
   base."total" as "total"
FROM (SELECT 30 AS total) as base

-- generated files

-- ==== <hammer>/v1r/v1r.malloy.materialize.malloy
##! experimental.persistence
import { totals__mat__base is totals } from 'v1r.malloy'

#@ persist name="totals"
source: totals__mat is totals__mat__base -> {
  select:
    total
}
