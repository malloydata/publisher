-- conformance: an extend block that drops and re-hides stored columns [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source dropped
-- sourceID: dropped@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: baad1890ef1e75c7ee3cf0080e36a326ba06bf1c153548bf4e4f79374477f545
-- compiler key: baad1890ef1e75c7ee3cf0080e36a326ba06bf1c153548bf4e4f79374477f545 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."id" as "id",
     base."region" as "region",
     base."status" as "status",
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
   base."region" as "region",
   base."amount" as "amount"
FROM __stage0 as base

-- ==== source rehidden
-- sourceID: rehidden@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 1b13fe4ddce7cf5710757591f52c3bd0dda8664ab18db4913f86212b1e1c7f67
-- compiler key: 1b13fe4ddce7cf5710757591f52c3bd0dda8664ab18db4913f86212b1e1c7f67 (the sourceEntityId)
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
   base."home_region" as "region_raw"
FROM __stage0 as base

-- generated files

-- ==== <pkg>/m.malloy
##! experimental { persistence access_modifiers }
import "raw.malloy"

                         
source: dropped is orders_raw -> {
  select: id, region, status, amount
} extend {
  except: status
  measure: total is amount.sum()
}

                          
source: rehidden is customers_raw -> {
  select: id, segment, home_region
} extend {
  rename: region_raw is home_region
} include { internal: region_raw; public: * } extend {
  measure: n is count()
  measure: west_n is count() { where: region_raw = 'west' }
}

-- ==== <pkg>/m.malloy.0.materialize-build.malloy
##! experimental.access_modifiers
##! experimental { persistence access_modifiers }
import "raw.malloy"

                         
source: dropped is orders_raw -> {
  select: id, region, status, amount
} extend {
  except: status
  measure: total is amount.sum()
}

                          
source: rehidden is customers_raw -> {
  select: id, segment, home_region
} extend {
  rename: region_raw is home_region
} include { public: region_raw; public: * } extend {
  measure: n is count()
  measure: west_n is count() { where: region_raw = 'west' }
} include { public: * }

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { dropped__mat__base is dropped } from 'm.malloy'
import { rehidden__mat__base is rehidden } from 'm.malloy.0.materialize-build.malloy'

#@ persist name="dropped"
source: dropped__mat is dropped__mat__base -> {
  select:
    id,
    region,
    amount
}

#@ persist name="rehidden"
source: rehidden__mat is rehidden__mat__base -> {
  select:
    id,
    segment,
    region_raw
}
