-- hammer/104-a-stored-parent-two-imports-away-is-stacked-on/tim/b.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/tim/a.malloy
-- connection: orders_pg
-- sourceEntityId: 341bbe6525570ea3b02dec1c10cb91840627ec5da86e1fed4559dd3263271458
-- compiler key: 341bbe6525570ea3b02dec1c10cb91840627ec5da86e1fed4559dd3263271458 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.tim_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source weekly
-- sourceID: weekly@<hammer>/tim/b.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/tim/a.malloy
-- sourceEntityId: 1c7e434889b5dfccf28469e456d164ffb483be8187c9cc6a3bb7aa0b1c26be05
-- compiler key: 1c7e434889b5dfccf28469e456d164ffb483be8187c9cc6a3bb7aa0b1c26be05 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.tim_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."order_date" as "order_date",
     base."total_amount" as "total_amount"
  FROM __stage0 as base
)
, __stage2 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."total_amount"),0) as "weekly_total"
  FROM __stage1 as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."weekly_total" as "weekly_total"
FROM __stage2 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."total_amount"),0) as "weekly_total"
  FROM built.daily as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."weekly_total" as "weekly_total"
FROM __stage0 as base

-- ==== source monthly
-- sourceID: monthly@<hammer>/tim/c.malloy
-- connection: orders_pg
-- reads: weekly@<hammer>/tim/b.malloy
-- sourceEntityId: 5906c09c0ebba4ef1ce987093b864f1366b7c282cfb3b85705197bb529357ee2
-- compiler key: 5906c09c0ebba4ef1ce987093b864f1366b7c282cfb3b85705197bb529357ee2 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.tim_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."order_date" as "order_date",
     base."total_amount" as "total_amount"
  FROM __stage0 as base
)
, __stage2 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."total_amount"),0) as "weekly_total"
  FROM __stage1 as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage3 AS (
  SELECT 
     base."order_date" as "order_date",
     base."weekly_total" as "weekly_total"
  FROM __stage2 as base
)
, __stage4 AS (
  SELECT 
     COALESCE(SUM(base."weekly_total"),0) as "grand_total"
  FROM __stage3 as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage4 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     COALESCE(SUM(base."weekly_total"),0) as "grand_total"
  FROM built.weekly as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage0 as base
