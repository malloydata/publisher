-- hammer/137-a-build-reads-a-joined-stored-source-from-another-files-table/xjs/counts.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source counts
-- sourceID: counts@<hammer>/xjs/counts.malloy
-- connection: orders_pg
-- sourceEntityId: 22b7ec86f1724d9959903911dd5335213bb14677700697b56c9e1e590c69cbf3
-- compiler key: 22b7ec86f1724d9959903911dd5335213bb14677700697b56c9e1e590c69cbf3 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COUNT(1) as "order_count"
  FROM public.xjs_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."order_count" as "order_count"
FROM __stage0 as base

-- ==== source daily
-- sourceID: daily@<hammer>/xjs/daily.malloy
-- connection: orders_pg
-- sourceEntityId: 6ba29cf1a8d4379703a526b022786b8100007f49a11e77bb7e769eeed3bd620c
-- compiler key: 6ba29cf1a8d4379703a526b022786b8100007f49a11e77bb7e769eeed3bd620c (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.xjs_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/xjs/rollup.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/xjs/daily.malloy, counts@<hammer>/xjs/counts.malloy
-- sourceEntityId: 9047161df45d270e813798fe9722911f58fc6db8a34a214ff736d1c105a979d6
-- compiler key: 9047161df45d270e813798fe9722911f58fc6db8a34a214ff736d1c105a979d6 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.xjs_orders as base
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
     COUNT(1) as "order_count"
  FROM public.xjs_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage3 AS (
  SELECT 
     base."order_date" as "order_date",
     base."order_count" as "order_count"
  FROM __stage2 as base
)
, __stage4 AS (
  SELECT 
     COALESCE(SUM(base."total_amount"),0) as "grand_total",
     COALESCE((
          SELECT SUM(a.val) as value
          FROM (
            SELECT UNNEST(list(distinct {key:c_0."__distinct_key", val: CASE WHEN c_0."__distinct_key" IS NOT NULL THEN c_0."order_count" END})) a
          )
        ),0) as "orders"
  FROM __stage1 as base
   LEFT JOIN (SELECT GEN_RANDOM_UUID() as "__distinct_key", x.*  FROM __stage3 as x) AS c_0
    ON base."order_date"=c_0."order_date"
)
SELECT 
   base."grand_total" as "grand_total",
   base."orders" as "orders"
FROM __stage4 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     COALESCE(SUM(base."total_amount"),0) as "grand_total",
     COALESCE((
          SELECT SUM(a.val) as value
          FROM (
            SELECT UNNEST(list(distinct {key:c_0."__distinct_key", val: CASE WHEN c_0."__distinct_key" IS NOT NULL THEN c_0."order_count" END})) a
          )
        ),0) as "orders"
  FROM built.daily as base
   LEFT JOIN (SELECT GEN_RANDOM_UUID() as "__distinct_key", x.*  FROM built.counts as x) AS c_0
    ON base."order_date"=c_0."order_date"
)
SELECT 
   base."grand_total" as "grand_total",
   base."orders" as "orders"
FROM __stage0 as base
