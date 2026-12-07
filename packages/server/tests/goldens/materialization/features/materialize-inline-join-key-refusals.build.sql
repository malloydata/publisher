-- feature: materialize inline= join key refusals: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source orders_by_cast
-- sourceID: orders_by_cast@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: d5a3d10af4d47e494b2ab6860fab90b0ee4d62602aefc187432b29218b0f5cb8
-- compiler key: d5a3d10af4d47e494b2ab6860fab90b0ee4d62602aefc187432b29218b0f5cb8 (the sourceEntityId)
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
   CAST(base."amount" AS BIGINT) as "amount_id",
   customers_0."id" as "customers__id",
   customers_0."name" as "customers__name",
   customers_0."segment" as "customers__segment",
   customers_0."home_region" as "customers__home_region",
   customers_0."signup_date" as "customers__signup_date"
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
  ON customers_0."id"=(CAST(base."amount" AS BIGINT))

-- ==== source orders_by_int
-- sourceID: orders_by_int@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: ce4d18fe5a98f709ebe2c807ffd7be1621b7754b3af5c30894a0e2bb3e1506fe
-- compiler key: ce4d18fe5a98f709ebe2c807ffd7be1621b7754b3af5c30894a0e2bb3e1506fe (the sourceEntityId)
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
   CAST(base."customer_id" AS INTEGER) as "customer_int",
   customers_0."id" as "customers__id",
   customers_0."name" as "customers__name",
   customers_0."segment" as "customers__segment",
   customers_0."home_region" as "customers__home_region",
   customers_0."signup_date" as "customers__signup_date"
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
  ON customers_0."id"=(CAST(base."customer_id" AS INTEGER))

-- generated files

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { orders_by_cast__mat__base is orders_by_cast } from 'm.malloy'
import { orders_by_cast__mat__unique__customers__source is customers_raw } from 'raw.malloy'
import { orders_by_int__mat__base is orders_by_int } from 'm.malloy'
import { orders_by_int__mat__unique__customers__source is customers_raw } from 'raw.malloy'

#@ persist name="orders_by_cast"
source: orders_by_cast__mat is orders_by_cast__mat__base -> {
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
    amount_id,
    customers__id is customers.id,
    customers__name is customers.name,
    customers__segment is customers.segment,
    customers__home_region is customers.home_region,
    customers__signup_date is customers.signup_date
}

query: orders_by_cast__mat__key_types is orders_by_cast__mat__base -> {
  select:
    k0_joined is `customers`.`id`
    k0_joining is `amount_id`
}

query: orders_by_cast__mat__unique__customers is orders_by_cast__mat__unique__customers__source -> {
  where: id is not null
  group_by: id
  aggregate: matches is count()
  having: matches > 1
  limit: 1
}

#@ persist name="orders_by_int"
source: orders_by_int__mat is orders_by_int__mat__base -> {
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
    customer_int,
    customers__id is customers.id,
    customers__name is customers.name,
    customers__segment is customers.segment,
    customers__home_region is customers.home_region,
    customers__signup_date is customers.signup_date
}

query: orders_by_int__mat__unique__customers is orders_by_int__mat__unique__customers__source -> {
  where: id is not null
  group_by: id
  aggregate: matches is count()
  having: matches > 1
  limit: 1
}
