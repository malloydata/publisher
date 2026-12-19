-- hammer/134-materialize-over-a-persist-base-in-the-warehouse/mpd/base.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source all_orders
-- sourceID: all_orders@<hammer>/mpd/base.malloy
-- connection: orders_pg
-- sourceEntityId: fd287dc2d7f9ce0491694a6c177cc6cfccffa5b42edaff918b50bb31f3105a27
-- compiler key: 390ee9396b08621def081a1385855d3f46b88513a7af58cc0430b188c954aba8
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
-- sourceEntityId: 58878fa727ad7d3153cd6dfacc581556a1ec0a24e4024e01c220b114f538811b
-- compiler key: 7028fe978bf2068792831dd783a1695450d768bcdae303147a400ab5ddcf7792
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
-- sourceEntityId: bef9f2f5a9a621cbeada3d5fccb3dcda7efd561e64419684e55aec632030bc36
-- compiler key: 5ff875198b388835613f3d47208c6941c6c2eec3833cc1a8b7bbfce0ddf54017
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
