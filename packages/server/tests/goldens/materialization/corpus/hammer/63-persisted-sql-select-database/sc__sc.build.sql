-- hammer/63-persisted-sql-select-database/sc/sc.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source raw
-- sourceID: raw@<hammer>/sc/sc.malloy
-- connection: orders_pg
-- sourceEntityId: 179512f5bb0a51e6dd3d16f4507f1b9481b2d7eea34615981c7394e36f96ce30
-- compiler key: 179512f5bb0a51e6dd3d16f4507f1b9481b2d7eea34615981c7394e36f96ce30 (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   base."amount" as "amount"
FROM (SELECT order_date, amount FROM public.sc_orders) as base

-- generated files

-- ==== <hammer>/sc/sc.malloy
##! experimental.persistence

                        
source: raw is orders_pg.sql('SELECT order_date, amount FROM public.sc_orders')

-- ==== <hammer>/sc/sc.malloy.materialize.malloy
##! experimental.persistence
import { raw__mat__base is raw } from 'sc.malloy'

#@ persist name="sc_raw"
source: raw__mat is raw__mat__base -> {
  select:
    order_date,
    amount
}
