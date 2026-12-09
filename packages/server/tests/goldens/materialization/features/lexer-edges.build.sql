-- feature: lexer edges: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source café
-- sourceID: café@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 84c304a37b7fbbfcffe27a118ec0b2b1b4d2d6087a12db433fcc18f57862c963
-- compiler key: 84c304a37b7fbbfcffe27a118ec0b2b1b4d2d6087a12db433fcc18f57862c963 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region" as "region",
     COUNT(1) as "größe"
  FROM (
    SELECT CAST(id AS BIGINT) AS id, CAST(customer_id AS BIGINT) AS customer_id,
           region, status,
           CAST(amount AS DOUBLE) AS amount, CAST(discount AS DOUBLE) AS discount,
           CAST(order_date AS DATE) AS order_date,
           CAST(created_at AS TIMESTAMP) AS created_at,
           CAST("order" AS BIGINT) AS "order"
    FROM read_csv('data/orders.csv', header=true, all_varchar=true)
  ) as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."region" as "region",
   base."größe" as "größe"
FROM __stage0 as base

-- ==== source via_sql
-- sourceID: via_sql@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 635f9b9a929091368b3ccee1bcbc7a1b3ae64736416461afaf01fb8bdfb254e9
-- compiler key: 635f9b9a929091368b3ccee1bcbc7a1b3ae64736416461afaf01fb8bdfb254e9 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region" as "region",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM (select * from (SELECT 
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
  )) as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."region" as "region",
   base."total" as "total"
FROM __stage0 as base

-- ==== source 注文
-- sourceID: 注文@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: f82b7a7c65d7a942ab50f90ce47c7d11515bc1234214e9c8e799d4dfe78ac652
-- compiler key: f82b7a7c65d7a942ab50f90ce47c7d11515bc1234214e9c8e799d4dfe78ac652 (the sourceEntityId)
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
   base."order" as "order",
   base."region" as "地域"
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

          
source: café is orders_raw -> { group_by: region; aggregate: größe is count() } extend {
  measure: summe is größe.sum()
}

#(materialize) name="orders_cjk"
source: 注文 is orders_raw extend {
  dimension: 地域 is region
  measure: 件数 is count()
}

          
source: via_sql is duckdb.sql("""select * from %{ orders_raw -> { select: region, amount } }""") -> { group_by: region; aggregate: total is amount.sum() }

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { `café__mat__base` is `café` } from 'm.malloy'
import { via_sql__mat__base is via_sql } from 'm.malloy'
import { `注文__mat__base` is `注文` } from 'm.malloy'

#@ persist name="caf_850f7dc4"
source: `café__mat` is `café__mat__base` -> {
  select:
    region,
    `größe`
}

#@ persist name="via_sql"
source: via_sql__mat is via_sql__mat__base -> {
  select:
    region,
    total
}

#@ persist name="orders_cjk"
source: `注文__mat` is `注文__mat__base` -> {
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
    `地域`
}
