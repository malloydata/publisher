-- fixture: persist-multi-level: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source orders_base
-- sourceID: orders_base@<pkg>/multi_level.malloy
-- connection: duckdb
-- sourceEntityId: 7e8b77732d06a2df896aac9526438eb30e53fbf1c8f279711b6bff8dd43a0217
-- compiler key: 87f64cf3bd3e429342c447a7ecaa143c96fcb0006cac2e957ef2219ab3fc6462
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."category" as "category",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM 'data/orders.csv' as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."category" as "category",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source orders_rollup
-- sourceID: orders_rollup@<pkg>/multi_level.malloy
-- connection: duckdb
-- reads: orders_base@<pkg>/multi_level.malloy
-- sourceEntityId: 1c346e36efbf285074a59af152c2719d4ce7bcb9d0f0b7657801caf0320c13b3
-- compiler key: 7c900d565ca2eca03b7a271030ad90123ad2e335d6fe093588feb56b776fba72
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."category" as "category",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM 'data/orders.csv' as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."category" as "category",
     base."total_amount" as "total_amount"
  FROM __stage0 as base
)
, __stage2 AS (
  SELECT 
     COUNT(1) as "category_count"
  FROM __stage1 as base
)
SELECT 
   base."category_count" as "category_count"
FROM __stage2 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     COUNT(1) as "category_count"
  FROM built.orders_base as base
)
SELECT 
   base."category_count" as "category_count"
FROM __stage0 as base

-- generated files

-- ==== <pkg>/multi_level.malloy.0.materialize-build.malloy
##! experimental.persistence

import { orders_base__mat } from 'multi_level.malloy.0.materialize-level.malloy'
source: raw_orders is duckdb.table('data/orders.csv')

// Upstream persist source: an aggregate over the base CSV.
#(materialize) name="orders_base"
source: orders_base is orders_base__mat

// Downstream persist source: references the persist upstream `orders_base`.
// A per-unit build of `orders_rollup` alone must REFERENCE orders_base's
// materialized table (via referenceManifest) rather than recompute it live.
#(materialize) name="orders_rollup"
source: orders_rollup is orders_base -> {
  aggregate: category_count is count()
}

-- ==== <pkg>/multi_level.malloy.0.materialize-level.malloy
##! experimental.persistence
import { orders_base__mat__base is orders_base } from 'multi_level.malloy'

#@ persist name="orders_base"
source: orders_base__mat is orders_base__mat__base -> {
  select:
    category,
    total_amount
}

-- ==== <pkg>/multi_level.malloy.1.materialize-level.malloy
##! experimental.persistence
import { orders_rollup__mat__base is orders_rollup } from 'multi_level.malloy.0.materialize-build.malloy'

#@ persist name="orders_rollup"
source: orders_rollup__mat is orders_rollup__mat__base -> {
  select:
    category_count
}

-- ==== <pkg>/multi_level.malloy.materialize.malloy
##! experimental.persistence
import { orders_base__mat } from 'multi_level.malloy.0.materialize-level.malloy'
import { orders_rollup__mat } from 'multi_level.malloy.1.materialize-level.malloy'
