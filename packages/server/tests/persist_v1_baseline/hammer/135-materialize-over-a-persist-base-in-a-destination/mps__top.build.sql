-- hammer/135-materialize-over-a-persist-base-in-a-destination/mps/top.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source all_orders
-- sourceID: all_orders@<hammer>/mps/base.malloy
-- connection: orders_pg
-- sourceEntityId: 66bb32846e5d71c65d11631aabd91ae23c355c9229c56815daa25ad5f4434499
-- compiler key: 66bb32846e5d71c65d11631aabd91ae23c355c9229c56815daa25ad5f4434499 (the sourceEntityId)
-- build SQL:
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM public.mps_orders as base

-- ==== source east
-- sourceID: east@<hammer>/mps/base.malloy
-- connection: orders_pg
-- sourceEntityId: 66bb32846e5d71c65d11631aabd91ae23c355c9229c56815daa25ad5f4434499
-- compiler key: 66bb32846e5d71c65d11631aabd91ae23c355c9229c56815daa25ad5f4434499 (the sourceEntityId)
-- build SQL:
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM public.mps_orders as base

-- ==== source west
-- sourceID: west@<hammer>/mps/top.malloy
-- connection: orders_pg
-- sourceEntityId: 66bb32846e5d71c65d11631aabd91ae23c355c9229c56815daa25ad5f4434499
-- compiler key: 66bb32846e5d71c65d11631aabd91ae23c355c9229c56815daa25ad5f4434499 (the sourceEntityId)
-- build SQL:
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM public.mps_orders as base
