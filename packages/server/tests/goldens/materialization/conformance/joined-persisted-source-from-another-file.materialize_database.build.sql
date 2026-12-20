-- conformance: joined persisted source from another file [materialize_database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source customer_dim
-- sourceID: customer_dim@<pkg>/dims.malloy
-- connection: duckdb
-- sourceEntityId: c766d3f19567e5686dc4d6296c3660cb037209c8cd2a4450d589379ccba97f49
-- compiler key: bf4286a91b893ea3bbeb2399ae99134474169fa1ea85a6dec9df7b2e2c845f59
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
-- sourceEntityId: c1773bb7cf47f8c80cfcec7b24c2cebf3f88052bd96f36a134a18635b1d47239
-- compiler key: ced04b2336c2cf76901620ecf674c5152d408fad1d03e7774cd61f272389778e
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

-- ==== <pkg>/dims.malloy.materialize.malloy
##! experimental.persistence
import { customer_dim__mat__base is customer_dim } from 'dims.malloy'

#@ persist name="customer_dim"
source: customer_dim__mat is customer_dim__mat__base -> {
  select:
    id,
    segment,
    home_region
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
