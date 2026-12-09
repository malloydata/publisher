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
-- sourceEntityId: 4b0ec554af1905888b26a4bd980cd535bf25e66dfa9dffc5484d45fad0be1505
-- compiler key: 4b0ec554af1905888b26a4bd980cd535bf25e66dfa9dffc5484d45fad0be1505 (the sourceEntityId)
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
     COALESCE(SUM(base."total_amount"),0) as "weekly_total"
  FROM __stage0 as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."weekly_total" as "weekly_total"
FROM __stage1 as base

-- ==== source monthly
-- sourceID: monthly@<hammer>/tim/c.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/tim/a.malloy
-- sourceEntityId: 9842dff641ded5cc37c32c2fff72a7ae3e8d06013e95c2d30b27dd5188e5d6b9
-- compiler key: 9842dff641ded5cc37c32c2fff72a7ae3e8d06013e95c2d30b27dd5188e5d6b9 (the sourceEntityId)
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
     COALESCE(SUM(base."total_amount"),0) as "weekly_total"
  FROM __stage0 as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage2 AS (
  SELECT 
     COALESCE(SUM(base."weekly_total"),0) as "grand_total"
  FROM __stage1 as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage2 as base
