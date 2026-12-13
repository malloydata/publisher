-- hammer/52-delete-run-reverts-live-database/rrc/rrc.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/rrc/rrc.malloy
-- connection: orders_pg
-- sourceEntityId: 1ed530eac275d65aeb4fe3bab92d6f8590596c7361a2f30c648368dfa5e38a0f
-- compiler key: 1ed530eac275d65aeb4fe3bab92d6f8590596c7361a2f30c648368dfa5e38a0f (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.rrc_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/rrc/rrc.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'rrc.malloy'

#@ persist name="rrc_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}
