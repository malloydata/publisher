-- conformance: materialize: an inline join_one on a composite key [materialize]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source with_day
-- sourceID: with_day@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: cf6c2281690c971942ff332467ce619bec171da2343df93aa5ed71cc4a4bef20
-- compiler key: cf6c2281690c971942ff332467ce619bec171da2343df93aa5ed71cc4a4bef20 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region" as "region",
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "day_total",
     COUNT(1) as "day_orders"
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
)
SELECT 
   base."id" as "id",
   base."customer_id" as "customer_id",
   base."region" as "region",
   base."status" as "status",
   base."amount" as "amount",
   base."discount" as "discount",
   base."order_date" as "order_date",
   base."created_at" as "created_at",
   base."order" as "order",
   d_0."region" as "d__region",
   d_0."order_date" as "d__order_date",
   d_0."day_total" as "d__day_total",
   d_0."day_orders" as "d__day_orders"
FROM (
  SELECT CAST(id AS BIGINT) AS id, CAST(customer_id AS BIGINT) AS customer_id,
         region, status,
         CAST(amount AS DOUBLE) AS amount, CAST(discount AS DOUBLE) AS discount,
         CAST(order_date AS DATE) AS order_date,
         CAST(created_at AS TIMESTAMP) AS created_at,
         CAST("order" AS BIGINT) AS "order"
  FROM read_csv('data/orders.csv', header=true, all_varchar=true)
) as base
 LEFT JOIN __stage0 AS d_0
  ON (base."region"=d_0."region") and (base."order_date"=d_0."order_date")

-- generated files

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { with_day__mat__base is with_day } from 'm.malloy'
import { with_day__mat__unique__d__source is region_day } from 'm.malloy'

#@ persist name="with_day" storage="lake"
source: with_day__mat is with_day__mat__base -> {
  select:
    id,
    customer_id,
    region,
    status,
    amount,
    discount,
    order_date,
    created_at,
    order,
    d__region is d.region,
    d__order_date is d.order_date,
    d__day_total is d.day_total,
    d__day_orders is d.day_orders
}

query: with_day__mat__unique__d is with_day__mat__unique__d__source -> {
  where: region is not null and order_date is not null
  group_by: region, order_date
  aggregate: matches is count()
  having: matches > 1
  limit: 1
}
