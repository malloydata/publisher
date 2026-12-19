-- hammer/63-persisted-sql-select-database/sc/sc.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source raw
-- sourceID: raw@<hammer>/sc/sc.malloy
-- connection: orders_pg
-- sourceEntityId: 28c8c0304aed7c9cb5c9f430562002d64bae972be18b791135d3e9d5c5d28a57
-- compiler key: cd0a260337a2b968dead4b34503d642b77c6be6882ea97807ca5db4a6bb3cee4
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
