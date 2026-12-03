-- conformance: rollup: a distinct count of a grain field [materialize]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source edges__rollup__region_who__1853ab9b
-- sourceID: edges__rollup__region_who__1853ab9b@<pkg>/m.malloy.preaggregate.malloy
-- connection: duckdb
-- sourceEntityId: b2dd79c0a03df002129d9666bcf3d2c3a43621278c33ec28bbf081619b2c1926
-- compiler key: b2dd79c0a03df002129d9666bcf3d2c3a43621278c33ec28bbf081619b2c1926 (the sourceEntityId)
-- build SQL:
SELECT 
   base."region" as "region",
   base."who" as "who",
   count(distinct base."who") as "whos__partial"
FROM (
  SELECT CAST(id AS BIGINT) AS id, region, who, CAST(x AS DOUBLE) AS x
  FROM (VALUES (1, 'north', 'Bob', '0.0'), (2, 'south', 'bob', '-0.0'),
               (3, 'north', 'BOB', 'NaN'), (4, 'south', 'al', 'NaN'),
               (5, 'east', NULL, NULL), (6, 'east', 'al', '1.5')) t(id, region, who, x)
) as base
GROUP BY 1,2
ORDER BY 3 desc NULLS LAST

-- ==== source edges__rollup__region_x__ef7c0114
-- sourceID: edges__rollup__region_x__ef7c0114@<pkg>/m.malloy.preaggregate.malloy
-- connection: duckdb
-- sourceEntityId: 52da1388b0ed640119b22fc0e216e294721f4e061f36d2accfc96e0afe24c95d
-- compiler key: 52da1388b0ed640119b22fc0e216e294721f4e061f36d2accfc96e0afe24c95d (the sourceEntityId)
-- build SQL:
SELECT 
   base."region" as "region",
   base."x" as "x",
   count(distinct base."x") as "xs__partial"
FROM (
  SELECT CAST(id AS BIGINT) AS id, region, who, CAST(x AS DOUBLE) AS x
  FROM (VALUES (1, 'north', 'Bob', '0.0'), (2, 'south', 'bob', '-0.0'),
               (3, 'north', 'BOB', 'NaN'), (4, 'south', 'al', 'NaN'),
               (5, 'east', NULL, NULL), (6, 'east', 'al', '1.5')) t(id, region, who, x)
) as base
GROUP BY 1,2
ORDER BY 3 desc NULLS LAST

-- ==== source edges_nocase__rollup__region_who__7fb48f05
-- sourceID: edges_nocase__rollup__region_who__7fb48f05@<pkg>/m.malloy.preaggregate.malloy
-- connection: duckdb
-- sourceEntityId: 2a56a3a39bfd8a19978e16541191b162892492e108cdae77df77adafb320844a
-- compiler key: 2a56a3a39bfd8a19978e16541191b162892492e108cdae77df77adafb320844a (the sourceEntityId)
-- build SQL:
SELECT 
   base."region" as "region",
   base."who" as "who",
   count(distinct base."who") as "whos__partial"
FROM (
  SELECT CAST(id AS BIGINT) AS id, region, who COLLATE NOCASE AS who
  FROM (VALUES (1, 'north', 'Bob'), (2, 'south', 'bob'), (3, 'north', 'BOB'),
               (4, 'south', 'al'), (5, 'east', NULL)) t(id, region, who)
) as base
GROUP BY 1,2
ORDER BY 3 desc NULLS LAST

-- ==== source no_orders__rollup__customer_id_region__7b76d6d5
-- sourceID: no_orders__rollup__customer_id_region__7b76d6d5@<pkg>/m.malloy.preaggregate.malloy
-- connection: duckdb
-- sourceEntityId: ef96ad4963250ead3c0eaa923beb5c060daab87fa3ca858c23558a1ca5e37079
-- compiler key: ef96ad4963250ead3c0eaa923beb5c060daab87fa3ca858c23558a1ca5e37079 (the sourceEntityId)
-- build SQL:
SELECT 
   base."customer_id" as "customer_id",
   base."region" as "region",
   count(distinct base."customer_id") as "none_buyers__partial"
FROM (
  SELECT CAST(id AS BIGINT) AS id, region, CAST(customer_id AS BIGINT) AS customer_id
  FROM (VALUES (1, 'north', 1)) t(id, region, customer_id) WHERE false
) as base
GROUP BY 1,2
ORDER BY 3 desc NULLS LAST

-- ==== source orders__rollup__created_day_region__40c3d535
-- sourceID: orders__rollup__created_day_region__40c3d535@<pkg>/m.malloy.preaggregate.malloy
-- connection: duckdb
-- sourceEntityId: ce05b8f3811d7576ea2a2b5915cdcf21c58bbedd4d92dd5ae864faf59791c62b
-- compiler key: ce05b8f3811d7576ea2a2b5915cdcf21c58bbedd4d92dd5ae864faf59791c62b (the sourceEntityId)
-- build SQL:
SELECT 
   DATE_TRUNC('day', base."created_at") as "created_day",
   base."region" as "region",
   count(distinct (DATE_TRUNC('day', base."created_at"))) as "order_days__partial"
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
ORDER BY 1 desc NULLS LAST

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

-- ==== source orders__rollup__lines_sku_region__b0495ef5
-- sourceID: orders__rollup__lines_sku_region__b0495ef5@<pkg>/m.malloy.preaggregate.malloy
-- connection: duckdb
-- sourceEntityId: d324595eca047184eb938b58fc95b616c3bf2a3fb8e225f7ea3888959c810f8b
-- compiler key: d324595eca047184eb938b58fc95b616c3bf2a3fb8e225f7ea3888959c810f8b (the sourceEntityId)
-- build SQL:
SELECT 
   lines_0."sku" as "lines__sku",
   base."region" as "region",
   count(distinct lines_0."sku") as "skus__partial"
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
  SELECT CAST(line_id AS BIGINT) AS line_id, CAST(order_id AS BIGINT) AS order_id,
         sku, CAST(qty AS BIGINT) AS qty
  FROM read_csv('data/lines.csv', header=true, all_varchar=true)
) AS lines_0
  ON lines_0."order_id"=base."id"
GROUP BY 1,2
ORDER BY 3 desc NULLS LAST

-- ==== source orders__rollup__region_twin_status__95354ee0
-- sourceID: orders__rollup__region_twin_status__95354ee0@<pkg>/m.malloy.preaggregate.malloy
-- connection: duckdb
-- sourceEntityId: 332b92e681df22bf604875ac5ded6fe0fd9c6369c116a81f669a449b54e164de
-- compiler key: 332b92e681df22bf604875ac5ded6fe0fd9c6369c116a81f669a449b54e164de (the sourceEntityId)
-- build SQL:
SELECT 
   base."region" as "region",
   twin_0."status" as "twin__status",
   count(distinct twin_0."status") as "twin_statuses__partial"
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
  SELECT CAST(id AS BIGINT) AS id, CAST(customer_id AS BIGINT) AS customer_id,
         region, status,
         CAST(amount AS DOUBLE) AS amount, CAST(discount AS DOUBLE) AS discount,
         CAST(order_date AS DATE) AS order_date,
         CAST(created_at AS TIMESTAMP) AS created_at,
         CAST("order" AS BIGINT) AS "order"
  FROM read_csv('data/orders.csv', header=true, all_varchar=true)
) AS twin_0
  ON twin_0."id"=base."id"
GROUP BY 1,2
ORDER BY 3 desc NULLS LAST

-- ==== source orders__rollup__customer_id_region_status__4fe4fff0
-- sourceID: orders__rollup__customer_id_region_status__4fe4fff0@<pkg>/m.malloy.preaggregate.malloy
-- connection: duckdb
-- sourceEntityId: 9b3d89f337c41b64ab32e0977b7265d9635d8b58155dd6213265ca6cbdd716f2
-- compiler key: 9b3d89f337c41b64ab32e0977b7265d9635d8b58155dd6213265ca6cbdd716f2 (the sourceEntityId)
-- build SQL:
SELECT 
   base."customer_id" as "customer_id",
   base."region" as "region",
   base."status" as "status",
   count(distinct base."customer_id") as "buyers_rs__partial",
   COUNT(1) as "orders_rs__partial",
   count(distinct base."status") as "statuses__partial"
FROM (
  SELECT CAST(id AS BIGINT) AS id, CAST(customer_id AS BIGINT) AS customer_id,
         region, status,
         CAST(amount AS DOUBLE) AS amount, CAST(discount AS DOUBLE) AS discount,
         CAST(order_date AS DATE) AS order_date,
         CAST(created_at AS TIMESTAMP) AS created_at,
         CAST("order" AS BIGINT) AS "order"
  FROM read_csv('data/orders.csv', header=true, all_varchar=true)
) as base
GROUP BY 1,2,3
ORDER BY 4 desc NULLS LAST

-- generated files

-- ==== <pkg>/m.malloy.preaggregate.malloy
##! experimental.persistence
import { edges__rollup_base is edges } from "m.malloy"
import { edges_nocase__rollup_base is edges_nocase } from "m.malloy"
import { no_orders__rollup_base is no_orders } from "m.malloy"
import { orders__rollup_base is orders } from "m.malloy"

#@ persist storage="lake"
source: edges__rollup__region_who__1853ab9b is edges__rollup_base -> {
  group_by:
    region
    who
  aggregate:
    whos__partial is count(who)
}

#@ persist storage="lake"
source: edges__rollup__region_x__ef7c0114 is edges__rollup_base -> {
  group_by:
    region
    x
  aggregate:
    xs__partial is count(x)
}

#@ persist storage="lake"
source: edges_nocase__rollup__region_who__7fb48f05 is edges_nocase__rollup_base -> {
  group_by:
    region
    who
  aggregate:
    whos__partial is count(who)
}

#@ persist storage="lake"
source: no_orders__rollup__customer_id_region__7b76d6d5 is no_orders__rollup_base -> {
  group_by:
    customer_id
    region
  aggregate:
    none_buyers__partial is count(customer_id)
}

#@ persist storage="lake"
source: orders__rollup__created_day_region__40c3d535 is orders__rollup_base -> {
  group_by:
    created_day
    region
  aggregate:
    order_days__partial is count(created_day)
}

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

#@ persist storage="lake"
source: orders__rollup__lines_sku_region__b0495ef5 is orders__rollup_base -> {
  group_by:
    lines__sku is lines.sku
    region
  aggregate:
    skus__partial is count(lines.sku)
}

#@ persist storage="lake"
source: orders__rollup__region_twin_status__95354ee0 is orders__rollup_base -> {
  group_by:
    region
    twin__status is twin.status
  aggregate:
    twin_statuses__partial is count(twin.status)
}

#@ persist storage="lake"
source: orders__rollup__customer_id_region_status__4fe4fff0 is orders__rollup_base -> {
  group_by:
    customer_id
    region
    status
  aggregate:
    buyers_rs__partial is count(customer_id)
    orders_rs__partial is count()
    statuses__partial is count(status)
}
