-- conformance: joined persisted source with hidden fields, from an index [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source customer_dim
-- sourceID: customer_dim@<pkg>/dims.malloy
-- connection: duckdb
-- sourceEntityId: d14b4a5efb2857d27e71fe2eaae8c5206671492506854fc37a6bfa2c53f2528e
-- compiler key: d14b4a5efb2857d27e71fe2eaae8c5206671492506854fc37a6bfa2c53f2528e (the sourceEntityId)
-- build SQL:
SELECT 
   base."id" as "id",
   base."segment" as "segment",
   base."home_region" as "home_region"
FROM (
  SELECT CAST(id AS BIGINT) AS id, name, segment, home_region,
         CAST(signup_date AS DATE) AS signup_date
  FROM read_csv('data/customers.csv', header=true, all_varchar=true)
) as base

-- ==== source order_facts
-- sourceID: order_facts@<pkg>/facts.malloy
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

-- ==== <pkg>/dims.malloy
##! experimental { persistence access_modifiers }
import "raw.malloy"

                              
source: customer_dim is customers_raw -> {
  select: id, segment, home_region
} include { internal: home_region; public: * } extend {
  primary_key: id
  private measure: west_rows is count() { where: home_region = 'west' }
  measure: west_n is west_rows + 0
}

-- ==== <pkg>/dims.malloy.0.materialize-build.malloy
##! experimental.access_modifiers
##! experimental { persistence access_modifiers }
import "raw.malloy"

                              
source: customer_dim is customers_raw -> {
  select: id, segment, home_region
} include { public: home_region; public: * } extend {
  primary_key: id
  measure: west_rows is count() { where: home_region = 'west' }
  measure: west_n is west_rows + 0
} include { public: * }

-- ==== <pkg>/dims.malloy.facts.malloy.0.materialize-chain.malloy
##! experimental { persistence access_modifiers }
import { customer_dim__mat } from './dims.malloy.materialize.malloy'
import "raw.malloy"

                              
source: customer_dim is customer_dim__mat

-- ==== <pkg>/dims.malloy.materialize.malloy
##! experimental.persistence
import { customer_dim__mat__base is customer_dim } from 'dims.malloy.0.materialize-build.malloy'

#@ persist name="customer_dim"
source: customer_dim__mat is customer_dim__mat__base

-- ==== <pkg>/facts.malloy
##! experimental { persistence }
import "raw.malloy"
import "dims.malloy"

                             
source: order_facts is orders_raw -> {
  select: id, customer_id, region, amount
} extend {
  join_one: c is customer_dim on customer_id = c.id
}

-- ==== <pkg>/facts.malloy.0.materialize-build.malloy
##! experimental { persistence }
import "raw.malloy"
import './dims.malloy.facts.malloy.0.materialize-chain.malloy'

                             
source: order_facts is orders_raw -> {
  select: id, customer_id, region, amount
} extend {
  join_one: c is customer_dim on customer_id = c.id
}

-- ==== <pkg>/facts.malloy.materialize.malloy
##! experimental.persistence
import { order_facts__mat__base is order_facts } from 'facts.malloy.0.materialize-build.malloy'

#@ persist name="order_facts"
source: order_facts__mat is order_facts__mat__base
