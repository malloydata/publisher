-- hammer/05-givens-refused/f1/f1.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source scoped_rollup
-- sourceID: scoped_rollup@<hammer>/f1/f1.malloy
-- connection: orders_pg
-- sourceEntityId: 269c35c90dee4883cd235f30808341e61b4d6f4246c1065dc916fd9c67755620
-- compiler key: 269c35c90dee4883cd235f30808341e61b4d6f4246c1065dc916fd9c67755620 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "t"
  FROM public.f1_orders as base
  WHERE true
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."t" as "t"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/f1/f1.malloy.materialize.malloy
##! experimental.persistence
import { scoped_rollup__mat__base is scoped_rollup } from 'f1.malloy'

#@ persist name="f1_scoped"
source: scoped_rollup__mat is scoped_rollup__mat__base -> {
  select:
    order_date,
    t
}
