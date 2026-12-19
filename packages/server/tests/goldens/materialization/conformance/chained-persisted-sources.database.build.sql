-- conformance: chained persisted sources [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source orders_base
-- sourceID: orders_base@<pkg>/base.malloy
-- connection: duckdb
-- sourceEntityId: 8c2bf9a494a8b47b9c6c6a775e60743cfd4d9aff10c10303af8020ffa8b5b370
-- compiler key: 8c2bf9a494a8b47b9c6c6a775e60743cfd4d9aff10c10303af8020ffa8b5b370 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region" as "region",
     base."status" as "status",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM (
    SELECT CAST(id AS BIGINT) AS id, CAST(customer_id AS BIGINT) AS customer_id,
           region, status,
           CAST(amount AS DOUBLE) AS amount, CAST(discount AS DOUBLE) AS discount,
           CAST(order_date AS DATE) AS order_date,
           CAST(created_at AS TIMESTAMP) AS created_at,
           CAST("order" AS BIGINT) AS "order"
    FROM read_csv('data/orders.csv', header=true, all_varchar=true)
  ) as base
  GROUP BY 1,2
  ORDER BY 3 desc NULLS LAST
)
SELECT 
   base."region" as "region",
   base."status" as "status",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source orders_rollup
-- sourceID: orders_rollup@<pkg>/base.malloy
-- connection: duckdb
-- reads: orders_base@<pkg>/base.malloy
-- sourceEntityId: 202664934aaffbb9650a550282e4fa1cacea869f8ec153cfea348fd0df64d6d2
-- compiler key: 202664934aaffbb9650a550282e4fa1cacea869f8ec153cfea348fd0df64d6d2 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region" as "region",
     base."status" as "status",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM (
    SELECT CAST(id AS BIGINT) AS id, CAST(customer_id AS BIGINT) AS customer_id,
           region, status,
           CAST(amount AS DOUBLE) AS amount, CAST(discount AS DOUBLE) AS discount,
           CAST(order_date AS DATE) AS order_date,
           CAST(created_at AS TIMESTAMP) AS created_at,
           CAST("order" AS BIGINT) AS "order"
    FROM read_csv('data/orders.csv', header=true, all_varchar=true)
  ) as base
  GROUP BY 1,2
  ORDER BY 3 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."region" as "region",
     base."status" as "status",
     base."total_amount" as "total_amount"
  FROM __stage0 as base
)
, __stage2 AS (
  SELECT 
     base."status" as "status",
     COUNT(1) as "regions",
     COALESCE(SUM(base."total_amount"),0) as "t"
  FROM __stage1 as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."status" as "status",
   base."regions" as "regions",
   base."t" as "t"
FROM __stage2 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     base."status" as "status",
     COUNT(1) as "regions",
     COALESCE(SUM(base."total_amount"),0) as "t"
  FROM built.orders_base as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."status" as "status",
   base."regions" as "regions",
   base."t" as "t"
FROM __stage0 as base

-- ==== source orders_rollup_x
-- sourceID: orders_rollup_x@<pkg>/rollup.malloy
-- connection: duckdb
-- reads: orders_base@<pkg>/base.malloy
-- sourceEntityId: 1a3bd096ce3e172e51ef090da9010d44e52124adb5bbda8e7d1db495cb03c91b
-- compiler key: 1a3bd096ce3e172e51ef090da9010d44e52124adb5bbda8e7d1db495cb03c91b (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region" as "region",
     base."status" as "status",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM (
    SELECT CAST(id AS BIGINT) AS id, CAST(customer_id AS BIGINT) AS customer_id,
           region, status,
           CAST(amount AS DOUBLE) AS amount, CAST(discount AS DOUBLE) AS discount,
           CAST(order_date AS DATE) AS order_date,
           CAST(created_at AS TIMESTAMP) AS created_at,
           CAST("order" AS BIGINT) AS "order"
    FROM read_csv('data/orders.csv', header=true, all_varchar=true)
  ) as base
  GROUP BY 1,2
  ORDER BY 3 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."region" as "region",
     base."status" as "status",
     base."total_amount" as "total_amount"
  FROM __stage0 as base
)
, __stage2 AS (
  SELECT 
     base."region" as "region",
     COUNT(1) as "statuses",
     COALESCE(SUM(base."total_amount"),0) as "t"
  FROM __stage1 as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."region" as "region",
   base."statuses" as "statuses",
   base."t" as "t"
FROM __stage2 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     base."region" as "region",
     COUNT(1) as "statuses",
     COALESCE(SUM(base."total_amount"),0) as "t"
  FROM built.orders_base as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."region" as "region",
   base."statuses" as "statuses",
   base."t" as "t"
FROM __stage0 as base

-- generated files

-- ==== <pkg>/base.malloy.0.materialize-build.malloy
##! experimental { persistence }
import { orders_base__mat } from 'base.malloy.0.materialize-level.malloy'
import "raw.malloy"

#(materialize) name="orders_base"
source: orders_base is orders_base__mat

#(materialize) name="orders_rollup"
source: orders_rollup is orders_base -> {
  group_by: status
  aggregate: regions is count(), t is total_amount.sum()
}

-- ==== <pkg>/base.malloy.0.materialize-level.malloy
##! experimental.persistence
import { orders_base__mat__base is orders_base } from 'base.malloy'

#@ persist name="orders_base"
source: orders_base__mat is orders_base__mat__base -> {
  select:
    region,
    status,
    total_amount
}

-- ==== <pkg>/base.malloy.1.materialize-level.malloy
##! experimental.persistence
import { orders_rollup__mat__base is orders_rollup } from 'base.malloy.0.materialize-build.malloy'

#@ persist name="orders_rollup"
source: orders_rollup__mat is orders_rollup__mat__base -> {
  select:
    status,
    regions,
    t
}

-- ==== <pkg>/base.malloy.materialize.malloy
##! experimental.persistence
import { orders_base__mat } from 'base.malloy.0.materialize-level.malloy'
import { orders_rollup__mat } from 'base.malloy.1.materialize-level.malloy'

-- ==== <pkg>/base.malloy.rollup.malloy.0.materialize-chain.malloy
##! experimental { persistence }
import { orders_base__mat } from './base.malloy.0.materialize-level.malloy'
import "raw.malloy"

#(materialize) name="orders_base"
source: orders_base is orders_base__mat

#(materialize) name="orders_rollup"
source: orders_rollup is orders_base -> {
  group_by: status
  aggregate: regions is count(), t is total_amount.sum()
}

-- ==== <pkg>/rollup.malloy.0.materialize-build.malloy
##! experimental { persistence }
import './base.malloy.rollup.malloy.0.materialize-chain.malloy'

#(materialize) name="orders_rollup_x"
source: orders_rollup_x is orders_base -> {
  group_by: region
  aggregate: statuses is count(), t is total_amount.sum()
}

-- ==== <pkg>/rollup.malloy.materialize.malloy
##! experimental.persistence
import { orders_base__mat } from 'base.malloy.0.materialize-level.malloy'
import { orders_rollup_x__mat__base is orders_rollup_x } from 'rollup.malloy.0.materialize-build.malloy'

#@ persist name="orders_rollup_x"
source: orders_rollup_x__mat is orders_rollup_x__mat__base -> {
  select:
    region,
    statuses,
    t
}
