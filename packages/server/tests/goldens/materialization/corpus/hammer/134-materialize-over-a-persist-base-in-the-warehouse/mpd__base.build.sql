-- hammer/134-materialize-over-a-persist-base-in-the-warehouse/mpd/base.malloy: build plan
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
-- reads: all_orders@<hammer>/mpd/base.malloy
-- sourceEntityId: 7028fe978bf2068792831dd783a1695450d768bcdae303147a400ab5ddcf7792
-- compiler key: 7028fe978bf2068792831dd783a1695450d768bcdae303147a400ab5ddcf7792 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."order_date" as "order_date",
     base."order_id" as "order_id",
     base."region" as "region"
  FROM public.mpd_orders as base
)
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM __stage0 as base
WHERE base."region"='east'
-- build SQL with every other planned source built:
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM built.all_orders as base
WHERE base."region"='east'

-- ==== source west
-- sourceID: west@<hammer>/mpd/top.malloy
-- connection: orders_pg
-- reads: all_orders@<hammer>/mpd/base.malloy
-- sourceEntityId: 5ff875198b388835613f3d47208c6941c6c2eec3833cc1a8b7bbfce0ddf54017
-- compiler key: 5ff875198b388835613f3d47208c6941c6c2eec3833cc1a8b7bbfce0ddf54017 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."order_date" as "order_date",
     base."order_id" as "order_id",
     base."region" as "region"
  FROM public.mpd_orders as base
)
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM __stage0 as base
WHERE base."region"='west'
-- build SQL with every other planned source built:
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM built.all_orders as base
WHERE base."region"='west'
