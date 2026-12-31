-- conformance: materialize: two sources joined across files [materialize_database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source mz_dim
-- sourceID: mz_dim@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 9e2a07c29737d9a76a49b08fcf6a223f9abaa9c6102852aa2461c7bd30869a19
-- compiler key: d97e22c42cac6734195188c4a825c6947067a776f362f519546a5e1190f1d900
-- build SQL:
SELECT 
   base."id" as "id",
   base."name" as "name",
   base."segment" as "segment",
   base."home_region" as "home_region",
   base."signup_date" as "signup_date"
FROM (
  SELECT CAST(id AS BIGINT) AS id, name, segment, home_region,
         CAST(signup_date AS DATE) AS signup_date
  FROM read_csv('data/customers.csv', header=true, all_varchar=true)
) as base

-- ==== source mz_fact
-- sourceID: mz_fact@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 18dc0a59a7f20bc0150d5b9265161680752ee4cd6b44b63db73e4785f65d1361
-- compiler key: eae11fcde4b5b91f7571923a182628d686e43b4d324795e8e63d896255f534eb
-- build SQL:
SELECT 
   base."id" as "id",
   base."customer_id" as "customer_id",
   base."region" as "region",
   base."status" as "status",
   base."amount" as "amount",
   base."discount" as "discount",
   base."order_date" as "order_date",
   base."created_at" as "created_at",
   base."order" as "order"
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

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { mz_dim__mat__base is mz_dim } from 'm.malloy'
import { mz_fact__mat__base is mz_fact } from 'm.malloy'

#@ persist name="mz_dim_database"
source: mz_dim__mat is mz_dim__mat__base -> {
  select:
    id,
    name,
    segment,
    home_region,
    signup_date
}

#@ persist name="mz_fact"
source: mz_fact__mat is mz_fact__mat__base -> {
  select:
    id,
    customer_id,
    region,
    status,
    amount,
    discount,
    order_date,
    created_at,
    order
}
