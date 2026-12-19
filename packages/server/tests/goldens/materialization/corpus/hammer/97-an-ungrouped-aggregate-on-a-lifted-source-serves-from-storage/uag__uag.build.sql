-- hammer/97-an-ungrouped-aggregate-on-a-lifted-source-serves-from-storage/uag/uag.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/uag/uag.malloy
-- connection: orders_pg
-- sourceEntityId: 3e75f73fd9eacbefeead7937d9606b9c842442a8e5bc1ab88c5b5913711bbc4a
-- compiler key: 3e75f73fd9eacbefeead7937d9606b9c842442a8e5bc1ab88c5b5913711bbc4a (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region" as "region",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM public.uag_orders as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."region" as "region",
   base."total" as "total"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/uag/uag.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'uag.malloy'

#@ persist name="uag_daily"
source: daily__mat is daily__mat__base -> {
  select:
    region,
    total
}
