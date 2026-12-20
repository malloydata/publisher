-- conformance: persist with a rolling window [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source recent_body
-- sourceID: recent_body@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 5a70bb0741e7b5da2fe63fb17f00f601f339d058a462847d5c97202fb2786e2c
-- compiler key: 4b6a62ecb74e4f92cbcb3d101a052e791a6ba061a4f3351721593ae7239ceee5
-- build SQL:
WITH __stage0 AS (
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
)
SELECT 
   base."id" as "id",
   base."region" as "region",
   base."amount" as "amount",
   base."created_at" as "created_at"
FROM __stage0 as base

-- ==== source recent_read
-- sourceID: recent_read@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 0aa9568d848e19bba4c51cf0484b38c62a0630051277d43f09f9f8806024a1b9
-- compiler key: 6c28f90ce6885ec0bd561386059fae6392092036bba3cc7848d361755ec25d1c
-- build SQL:
WITH __stage0 AS (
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
)
SELECT 
   base."id" as "id",
   base."region" as "region",
   base."amount" as "amount",
   base."created_at" as "created_at"
FROM __stage0 as base
WHERE base."created_at">=((LOCALTIMESTAMP - INTERVAL (3650) day))

-- generated files

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { recent_body__mat__base is recent_body } from 'm.malloy'
import { recent_read__mat__base is recent_read } from 'm.malloy'

#@ persist name="recent_body"
source: recent_body__mat is recent_body__mat__base -> {
  select:
    id,
    region,
    amount,
    created_at
}

#@ persist name="recent_read"
source: recent_read__mat is recent_read__mat__base -> {
  select:
    id,
    region,
    amount,
    created_at
}
