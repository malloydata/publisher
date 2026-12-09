-- hammer/28-bad-manifest-location/bml/bml.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/bml/bml.malloy
-- connection: orders_pg
-- sourceEntityId: 607f9989795c8498ff53b40428be5895fc0986fdda931ee77a317cc505c396fa
-- compiler key: 607f9989795c8498ff53b40428be5895fc0986fdda931ee77a317cc505c396fa (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.bml_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/bml/bml.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'bml.malloy'

#@ persist name="bml_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}
