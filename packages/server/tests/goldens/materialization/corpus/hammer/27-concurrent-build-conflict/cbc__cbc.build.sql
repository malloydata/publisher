-- hammer/27-concurrent-build-conflict/cbc/cbc.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/cbc/cbc.malloy
-- connection: orders_pg
-- sourceEntityId: 91b786d69efc27908e4e4bb40fdbcda2f82d71ba0eba6e37d5c61b8902b50f5d
-- compiler key: 91b786d69efc27908e4e4bb40fdbcda2f82d71ba0eba6e37d5c61b8902b50f5d (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.cbc_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/cbc/cbc.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'cbc.malloy'

#@ persist name="cbc_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}
