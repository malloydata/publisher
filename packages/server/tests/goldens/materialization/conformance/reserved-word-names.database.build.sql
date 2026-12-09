-- conformance: reserved-word names [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source month
-- sourceID: month@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 506790f386a062d41ddcf1ebc52dcb1313c9a71c07ed5b97cbdc1a72c7067220
-- compiler key: 506790f386a062d41ddcf1ebc52dcb1313c9a71c07ed5b97cbdc1a72c7067220 (the sourceEntityId)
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
-- sourceEntityId: f4c625d477b98206d172cedd4c593f384037d09cbe230405a47b44a43fa84627
-- compiler key: f4c625d477b98206d172cedd4c593f384037d09cbe230405a47b44a43fa84627 (the sourceEntityId)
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

-- ==== <pkg>/m.malloy
##! experimental { persistence }
import "raw.malloy"

                       
source: `order` is orders_raw -> {
  group_by: `order`, `select` is status
  aggregate: `count` is count(), amt is amount.sum()
} extend {
  measure: `group` is amt.sum()
}

                       
source: `month` is orders_raw -> {
  group_by: `month` is month(order_date), `group` is region
  aggregate: total is amount.sum()
}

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
