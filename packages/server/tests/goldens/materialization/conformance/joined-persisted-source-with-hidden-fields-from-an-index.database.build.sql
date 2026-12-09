-- conformance: joined persisted source with hidden fields, from an index [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source customer_dim
-- sourceID: customer_dim@<pkg>/dims.malloy
-- connection: duckdb
-- sourceEntityId: bf4286a91b893ea3bbeb2399ae99134474169fa1ea85a6dec9df7b2e2c845f59
-- compiler key: bf4286a91b893ea3bbeb2399ae99134474169fa1ea85a6dec9df7b2e2c845f59 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."id" as "id",
     base."segment" as "segment",
     base."home_region" as "home_region"
  FROM (
    SELECT CAST(id AS BIGINT) AS id, name, segment, home_region,
           CAST(signup_date AS DATE) AS signup_date
    FROM read_csv('data/customers.csv', header=true, all_varchar=true)
  ) as base
)
SELECT 
   base."id" as "id",
   base."segment" as "segment",
   base."home_region" as "home_region"
FROM __stage0 as base

-- ==== source order_facts
-- sourceID: order_facts@<pkg>/facts.malloy
-- connection: duckdb
-- sourceEntityId: ced04b2336c2cf76901620ecf674c5152d408fad1d03e7774cd61f272389778e
-- compiler key: ced04b2336c2cf76901620ecf674c5152d408fad1d03e7774cd61f272389778e (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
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
)
SELECT 
   base."id" as "id",
   base."customer_id" as "customer_id",
   base."region" as "region",
   base."amount" as "amount"
FROM __stage0 as base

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

-- ==== <pkg>/dims.malloy.materialize.malloy
##! experimental.persistence
import { customer_dim__mat__base is customer_dim } from 'dims.malloy.0.materialize-build.malloy'

#@ persist name="customer_dim"
source: customer_dim__mat is customer_dim__mat__base -> {
  select:
    id,
    segment,
    home_region
}

-- ==== <pkg>/facts.malloy
##! experimental { persistence }
import "raw.malloy"
import "dims.malloy"

                             
source: order_facts is orders_raw -> {
  select: id, customer_id, region, amount
} extend {
  join_one: c is customer_dim on customer_id = c.id
}

-- ==== <pkg>/facts.malloy.materialize.malloy
##! experimental.persistence
import { order_facts__mat__base is order_facts } from 'facts.malloy'

#@ persist name="order_facts"
source: order_facts__mat is order_facts__mat__base -> {
  select:
    id,
    customer_id,
    region,
    amount
}
