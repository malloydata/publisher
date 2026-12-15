-- hammer/63-persisted-sql-select-database/sc/sc.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source raw
-- sourceID: raw@<hammer>/sc/sc.malloy
-- connection: orders_pg
-- sourceEntityId: cd0a260337a2b968dead4b34503d642b77c6be6882ea97807ca5db4a6bb3cee4
-- compiler key: cd0a260337a2b968dead4b34503d642b77c6be6882ea97807ca5db4a6bb3cee4 (the sourceEntityId)
-- build SQL:
SELECT order_date, amount FROM public.sc_orders

-- generated files

-- ==== <hammer>/sc/sc.malloy
##! experimental.persistence

                        
source: raw is orders_pg.sql('SELECT order_date, amount FROM public.sc_orders')

-- ==== <hammer>/sc/sc.malloy.materialize.malloy
##! experimental.persistence
import { raw__mat__base is raw } from 'sc.malloy'

#@ persist name="sc_raw"
source: raw__mat is raw__mat__base
