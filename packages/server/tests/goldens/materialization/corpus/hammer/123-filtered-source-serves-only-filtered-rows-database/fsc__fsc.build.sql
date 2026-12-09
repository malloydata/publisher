-- hammer/123-filtered-source-serves-only-filtered-rows-database/fsc/fsc.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source high_value
-- sourceID: high_value@<hammer>/fsc/fsc.malloy
-- connection: orders_pg
-- sourceEntityId: 484f6da1d9ece2cb646ba5f83f42ce790bea2b0e6afe4acc1d697de576683418
-- compiler key: 484f6da1d9ece2cb646ba5f83f42ce790bea2b0e6afe4acc1d697de576683418 (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_id" as "order_id",
   base."amount" as "amount"
FROM (SELECT order_id, amount FROM public.fsc_orders) as base
WHERE base."amount">=100

-- generated files

-- ==== <hammer>/fsc/fsc.malloy
##! experimental.persistence

source: raw is orders_pg.sql('SELECT order_id, amount FROM public.fsc_orders')

                                
source: high_value is raw extend {
  where: amount >= 100
}

-- ==== <hammer>/fsc/fsc.malloy.materialize.malloy
##! experimental.persistence
import { high_value__mat__base is high_value } from 'fsc.malloy'

#@ persist name="fsc_high_value"
source: high_value__mat is high_value__mat__base -> {
  select:
    order_id,
    amount
}
