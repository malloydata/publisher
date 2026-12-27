-- hammer/123-filtered-source-serves-only-filtered-rows-database/fsc/fsc.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source high_value
-- sourceID: high_value@<hammer>/fsc/fsc.malloy
-- connection: orders_pg
-- sourceEntityId: 7b4b10984021f22a6779c0c14eae8b1929e723d490ccedf3f3d1d45dc0a800d7
-- compiler key: 484f6da1d9ece2cb646ba5f83f42ce790bea2b0e6afe4acc1d697de576683418
-- build SQL:
SELECT 
   base."order_id" as "order_id",
   base."amount" as "amount"
FROM (SELECT order_id, amount FROM public.fsc_orders) as base
WHERE base."amount">=100

-- generated files

-- ==== <hammer>/fsc/fsc.malloy.materialize.malloy
##! experimental.persistence
import { high_value__mat__base is high_value } from 'fsc.malloy'

#@ persist name="fsc_high_value"
source: high_value__mat is high_value__mat__base -> {
  select:
    order_id,
    amount
}
