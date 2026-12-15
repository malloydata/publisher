-- hammer/123-filtered-source-serves-only-filtered-rows-database/fsc/fsc.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source high_value
-- sourceID: high_value@<hammer>/fsc/fsc.malloy
-- connection: orders_pg
-- sourceEntityId: 3a00145107d56d0efac2c2b9848ad4d707d854074c6ed879aa92ea34cd113ba8
-- compiler key: 3a00145107d56d0efac2c2b9848ad4d707d854074c6ed879aa92ea34cd113ba8 (the sourceEntityId)
-- build SQL:
SELECT order_id, amount FROM public.fsc_orders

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
source: high_value__mat is high_value__mat__base
