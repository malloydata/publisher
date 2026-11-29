-- conformance: rollup: a distinct count of a grain field [materialize]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source orders__rollup__customer_id_region__a9f844a2
-- sourceID: orders__rollup__customer_id_region__a9f844a2@<pkg>/m.malloy.preaggregate.malloy
-- connection: duckdb
-- sourceEntityId: c16967a2220e692a7cb66aa592ebc82c58ddbff983df1cff3f01dfdebfebdbfa
-- compiler key: c16967a2220e692a7cb66aa592ebc82c58ddbff983df1cff3f01dfdebfebdbfa (the sourceEntityId)
-- build SQL:
SELECT 
   base."customer_id" as "customer_id",
   base."region" as "region",
   count(distinct base."customer_id") as "buyers__partial",
   COALESCE(SUM(base."amount"),0) as "revenue__partial",
   COALESCE(SUM(base."amount"),0) as "revenue_per_buyer__partial0",
   count(distinct base."customer_id") as "revenue_per_buyer__partial1",
   count(distinct CASE WHEN base."status"='shipped' THEN base."customer_id" END) as "shipped_buyers__partial"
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

-- ==== source orders__rollup__customers_segment_region__f4c3cf90
-- sourceID: orders__rollup__customers_segment_region__f4c3cf90@<pkg>/m.malloy.preaggregate.malloy
-- connection: duckdb
-- sourceEntityId: 6c1fa2b7d07c6d59b4afb9296587794bd65205a2c96eebea44eec4b7d3f02bac
-- compiler key: 6c1fa2b7d07c6d59b4afb9296587794bd65205a2c96eebea44eec4b7d3f02bac (the sourceEntityId)
-- build SQL:
SELECT 
   customers_0."segment" as "customers__segment",
   base."region" as "region",
   count(distinct customers_0."segment") as "segments__partial"
FROM (
  SELECT CAST(id AS BIGINT) AS id, CAST(customer_id AS BIGINT) AS customer_id,
         region, status,
         CAST(amount AS DOUBLE) AS amount, CAST(discount AS DOUBLE) AS discount,
         CAST(order_date AS DATE) AS order_date,
         CAST(created_at AS TIMESTAMP) AS created_at,
         CAST("order" AS BIGINT) AS "order"
  FROM read_csv('data/orders.csv', header=true, all_varchar=true)
) as base
 LEFT JOIN (
  SELECT CAST(id AS BIGINT) AS id, name, segment, home_region,
         CAST(signup_date AS DATE) AS signup_date
  FROM read_csv('data/customers.csv', header=true, all_varchar=true)
) AS customers_0
  ON customers_0."id"=base."customer_id"
GROUP BY 1,2
ORDER BY 3 desc NULLS LAST

-- generated files

-- ==== <pkg>/m.malloy.preaggregate.malloy
##! experimental.persistence
import { orders__rollup_base is orders } from "m.malloy"

#@ persist storage="lake"
source: orders__rollup__customer_id_region__a9f844a2 is orders__rollup_base -> {
  group_by:
    customer_id
    region
  aggregate:
    buyers__partial is count(customer_id)
    revenue__partial is amount.sum()
    revenue_per_buyer__partial0 is amount.sum()
    revenue_per_buyer__partial1 is count(customer_id)
    shipped_buyers__partial is count(customer_id) { where: status = 'shipped' }
}

#@ persist storage="lake"
source: orders__rollup__customers_segment_region__f4c3cf90 is orders__rollup_base -> {
  group_by:
    customers__segment is customers.segment
    region
  aggregate:
    segments__partial is count(customers.segment)
}
