-- hammer/134-materialize-over-a-persist-base-in-the-warehouse/mpd/base.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source all_orders
-- sourceID: all_orders@<hammer>/mpd/base.malloy
-- connection: orders_pg
-- sourceEntityId: f54185d748454c22b9ad8a147d1c6130777099d2689be0a9bfc3d4eba61b0ef9
-- compiler key: f54185d748454c22b9ad8a147d1c6130777099d2689be0a9bfc3d4eba61b0ef9 (the sourceEntityId)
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

-- ==== source east
-- sourceID: east@<hammer>/mpd/base.malloy
-- connection: orders_pg
-- reads: all_orders@<hammer>/mpd/base.malloy
-- sourceEntityId: 0d4dd7752e4602218d57c4a84f452c772b1464e8060fcbdc4d2eff9895614f3a
-- compiler key: 0d4dd7752e4602218d57c4a84f452c772b1464e8060fcbdc4d2eff9895614f3a (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."order_date" as "order_date",
     base."order_id" as "order_id",
     base."region" as "region"
  FROM public.mpd_orders as base
)
, __stage1 AS (
  SELECT 
     base."amount" as "amount",
     base."order_date" as "order_date",
     base."order_id" as "order_id",
     base."region" as "region"
  FROM __stage0 as base
)
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM __stage1 as base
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
-- sourceEntityId: 967a9dfe297ccda48216a7620f92ad98ff3bf1dc2fb4bc1c8b2202b753b92348
-- compiler key: 967a9dfe297ccda48216a7620f92ad98ff3bf1dc2fb4bc1c8b2202b753b92348 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."order_date" as "order_date",
     base."order_id" as "order_id",
     base."region" as "region"
  FROM public.mpd_orders as base
)
, __stage1 AS (
  SELECT 
     base."amount" as "amount",
     base."order_date" as "order_date",
     base."order_id" as "order_id",
     base."region" as "region"
  FROM __stage0 as base
)
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM __stage1 as base
WHERE base."region"='west'
-- build SQL with every other planned source built:
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM built.all_orders as base
WHERE base."region"='west'
