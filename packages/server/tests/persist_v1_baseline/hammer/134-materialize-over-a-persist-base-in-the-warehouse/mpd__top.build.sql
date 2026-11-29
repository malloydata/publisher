-- hammer/134-materialize-over-a-persist-base-in-the-warehouse/mpd/top.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source all_orders
-- sourceID: all_orders@<hammer>/mpd/base.malloy
-- connection: orders_pg
-- sourceEntityId: 390ee9396b08621def081a1385855d3f46b88513a7af58cc0430b188c954aba8
-- compiler key: 390ee9396b08621def081a1385855d3f46b88513a7af58cc0430b188c954aba8 (the sourceEntityId)
-- build SQL:
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM public.mpd_orders as base

-- ==== source east
-- sourceID: east@<hammer>/mpd/base.malloy
-- connection: orders_pg
-- sourceEntityId: 390ee9396b08621def081a1385855d3f46b88513a7af58cc0430b188c954aba8
-- compiler key: 390ee9396b08621def081a1385855d3f46b88513a7af58cc0430b188c954aba8 (the sourceEntityId)
-- build SQL:
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM public.mpd_orders as base

-- ==== source west
-- sourceID: west@<hammer>/mpd/top.malloy
-- connection: orders_pg
-- sourceEntityId: 390ee9396b08621def081a1385855d3f46b88513a7af58cc0430b188c954aba8
-- compiler key: 390ee9396b08621def081a1385855d3f46b88513a7af58cc0430b188c954aba8 (the sourceEntityId)
-- build SQL:
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM public.mpd_orders as base
