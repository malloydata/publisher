-- conformance: persist with a rolling window [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source recent_body
-- sourceID: recent_body@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 5a70bb0741e7b5da2fe63fb17f00f601f339d058a462847d5c97202fb2786e2c
-- compiler key: 107d1dd8522aeeba7588cf8afc6b8843d802c6e5edde9a26b5176861e3394e7e
-- build SQL:
SELECT 
   base."id" as "id",
   base."region" as "region",
   base."amount" as "amount",
   base."created_at" as "created_at"
FROM (
  SELECT CAST(id AS BIGINT) AS id, CAST(customer_id AS BIGINT) AS customer_id,
         region, status,
         CAST(amount AS DOUBLE) AS amount, CAST(discount AS DOUBLE) AS discount,
         CAST(order_date AS DATE) AS order_date,
         CAST(created_at AS TIMESTAMP) AS created_at,
         CAST("order" AS BIGINT) AS "order"
  FROM read_csv('data/orders.csv', header=true, all_varchar=true)
) as base
WHERE base."created_at">=((LOCALTIMESTAMP - INTERVAL (3650) day))

-- ==== source recent_read
-- sourceID: recent_read@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 0aa9568d848e19bba4c51cf0484b38c62a0630051277d43f09f9f8806024a1b9
-- compiler key: b8e1660417d152c47e6402d43cac5b3445a682feaa4410edbedb9791919eaee3
-- build SQL:
SELECT 
   base."id" as "id",
   base."region" as "region",
   base."amount" as "amount",
   base."created_at" as "created_at"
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

                             
source: recent_body is orders_raw -> {
  where: created_at >= now - 3650 days
  select: id, region, amount, created_at
} extend {
  measure: total is amount.sum()
}

                             
source: recent_read is orders_raw -> {
  select: id, region, amount, created_at
} extend {
  where: created_at >= now - 3650 days
  measure: total is amount.sum()
}

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { recent_body__mat__base is recent_body } from 'm.malloy'
import { recent_read__mat__base is recent_read } from 'm.malloy'

#@ persist name="recent_body"
source: recent_body__mat is recent_body__mat__base

#@ persist name="recent_read"
source: recent_read__mat is recent_read__mat__base
