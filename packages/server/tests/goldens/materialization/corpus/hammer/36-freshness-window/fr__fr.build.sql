-- hammer/36-freshness-window/fr/fr.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/fr/fr.malloy
-- connection: orders_pg
-- sourceEntityId: 6b48a8bd35a87db444beca6d07a5bc865a140ef6d21ba96e89385d4ec7a4d06d
-- compiler key: 6b48a8bd35a87db444beca6d07a5bc865a140ef6d21ba96e89385d4ec7a4d06d (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.fr_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/fr/fr.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'fr.malloy'

#@ persist name="fr_daily" freshness.fallback="live" freshness.window="1h"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}
