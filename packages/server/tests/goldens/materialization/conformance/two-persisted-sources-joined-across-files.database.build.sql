-- conformance: two persisted sources joined across files [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source dim_c
-- sourceID: dim_c@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 820d6af004bafcff7762f225f8837cdf222b2d7dfa966299a5f66b074f48d280
-- compiler key: 820d6af004bafcff7762f225f8837cdf222b2d7dfa966299a5f66b074f48d280 (the sourceEntityId)
-- build SQL:
SELECT 
   base."id" as "id",
   base."segment" as "segment"
FROM (
  SELECT CAST(id AS BIGINT) AS id, name, segment, home_region,
         CAST(signup_date AS DATE) AS signup_date
  FROM read_csv('data/customers.csv', header=true, all_varchar=true)
) as base

-- ==== source fact_s
-- sourceID: fact_s@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: f68477c5c4c6c8217554876309cf1fe3d9adc67f71f024f9e5ccfd74d6ad1bee
-- compiler key: f68477c5c4c6c8217554876309cf1fe3d9adc67f71f024f9e5ccfd74d6ad1bee (the sourceEntityId)
-- build SQL:
SELECT 
   base."id" as "id",
   base."customer_id" as "customer_id",
   base."region" as "region",
   base."amount" as "amount"
FROM (
  SELECT CAST(id AS BIGINT) AS id, CAST(customer_id AS BIGINT) AS customer_id,
         region, status,
         CAST(amount AS DOUBLE) AS amount, CAST(discount AS DOUBLE) AS discount,
         CAST(order_date AS DATE) AS order_date,
         CAST(created_at AS TIMESTAMP) AS created_at,
         CAST("order" AS BIGINT) AS "order"
  FROM read_csv('data/orders.csv', header=true, all_varchar=true)
) as base

-- generated files

-- ==== <pkg>/m.malloy
##! experimental { persistence }
import "raw.malloy"

                              
source: dim_c is customers_raw -> {
  select: id, segment
} extend {
  primary_key: id
}

                               
source: fact_s is orders_raw -> {
  select: id, customer_id, region, amount
} extend {
  measure: total is amount.sum()
}

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { dim_c__mat__base is dim_c } from 'm.malloy'
import { fact_s__mat__base is fact_s } from 'm.malloy'

#@ persist name="dim_database"
source: dim_c__mat is dim_c__mat__base

#@ persist name="fact_database"
source: fact_s__mat is fact_s__mat__base
