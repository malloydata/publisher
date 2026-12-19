-- hammer/92-an-intermediate-declared-in-an-imported-model-is-carried/cim/base.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/cim/base.malloy
-- connection: orders_pg
-- sourceEntityId: 8ed3be883850b9b58465ea74578eb2e85d793b47ed1f8d101a9c019f382c43f8
-- compiler key: 8ed3be883850b9b58465ea74578eb2e85d793b47ed1f8d101a9c019f382c43f8 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount",
     COUNT(1) as "order_count"
  FROM public.cim_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount",
   base."order_count" as "order_count"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/cim/agg.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/cim/base.malloy
-- sourceEntityId: 6cfce3ccaefda77a0c45dfc5d4ebbcd616e4baa70340c1191ef08d99ae2c0055
-- compiler key: 6cfce3ccaefda77a0c45dfc5d4ebbcd616e4baa70340c1191ef08d99ae2c0055 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount",
     COUNT(1) as "order_count"
  FROM public.cim_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."order_date" as "order_date",
     base."total_amount" as "total_amount",
     base."order_count" as "order_count"
  FROM __stage0 as base
)
, __stage2 AS (
  SELECT 
     base."order_count" as "order_count",
     base."order_date" as "order_date",
     base."total_amount" as "total_amount"
  FROM __stage1 as base
)
, __stage3 AS (
  SELECT 
     COALESCE(SUM(base."total_amount"),0) as "grand_total"
  FROM __stage2 as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage3 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     base."order_count" as "order_count",
     base."order_date" as "order_date",
     base."total_amount" as "total_amount"
  FROM built.daily as base
)
, __stage1 AS (
  SELECT 
     COALESCE(SUM(base."total_amount"),0) as "grand_total"
  FROM __stage0 as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage1 as base
