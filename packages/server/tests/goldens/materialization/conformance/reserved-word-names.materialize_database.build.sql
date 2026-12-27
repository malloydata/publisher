-- conformance: reserved-word names [materialize_database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source month
-- sourceID: month@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: bd9f274664239c6c275f76053cc6830cd5fbd0e80794638fdc8319f3f85e15a4
-- compiler key: 506790f386a062d41ddcf1ebc52dcb1313c9a71c07ed5b97cbdc1a72c7067220
-- build SQL:
WITH __stage0 AS (
  SELECT 
     EXTRACT(month FROM base."order_date") as "month",
     base."region" as "group",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM (
    SELECT CAST(id AS BIGINT) AS id, CAST(customer_id AS BIGINT) AS customer_id,
           region, status,
           CAST(amount AS DOUBLE) AS amount, CAST(discount AS DOUBLE) AS discount,
           CAST(order_date AS DATE) AS order_date,
           CAST(created_at AS TIMESTAMP) AS created_at,
           CAST("order" AS BIGINT) AS "order"
    FROM read_csv('data/orders.csv', header=true, all_varchar=true)
  ) as base
  GROUP BY 1,2
  ORDER BY 3 desc NULLS LAST
)
SELECT 
   base."month" as "month",
   base."group" as "group",
   base."total" as "total"
FROM __stage0 as base

-- ==== source order
-- sourceID: order@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 42e6fd01a7132d5e4e00c3787286f32d714011ffbc815ef2fc8030849a851094
-- compiler key: f4c625d477b98206d172cedd4c593f384037d09cbe230405a47b44a43fa84627
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order" as "order",
     base."status" as "select",
     COUNT(1) as "count",
     COALESCE(SUM(base."amount"),0) as "amt"
  FROM (
    SELECT CAST(id AS BIGINT) AS id, CAST(customer_id AS BIGINT) AS customer_id,
           region, status,
           CAST(amount AS DOUBLE) AS amount, CAST(discount AS DOUBLE) AS discount,
           CAST(order_date AS DATE) AS order_date,
           CAST(created_at AS TIMESTAMP) AS created_at,
           CAST("order" AS BIGINT) AS "order"
    FROM read_csv('data/orders.csv', header=true, all_varchar=true)
  ) as base
  GROUP BY 1,2
  ORDER BY 3 desc NULLS LAST
)
SELECT 
   base."order" as "order",
   base."select" as "select",
   base."count" as "count",
   base."amt" as "amt"
FROM __stage0 as base

-- generated files

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { month__mat__base is `month` } from 'm.malloy'
import { order__mat__base is order } from 'm.malloy'

#@ persist name="month"
source: month__mat is month__mat__base -> {
  select:
    `month`,
    group,
    total
}

#@ persist name="order"
source: order__mat is order__mat__base -> {
  select:
    order,
    `select`,
    `count`,
    amt
}
