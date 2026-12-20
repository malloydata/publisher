-- fixture: persist-multi-level: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source orders_base
-- sourceID: orders_base@<pkg>/multi_level.malloy
-- connection: duckdb
-- sourceEntityId: 7e8b77732d06a2df896aac9526438eb30e53fbf1c8f279711b6bff8dd43a0217
-- compiler key: 54d09a855ffdde69ba0ad3118d97631e8b6a42e40ec038c4b4e52846cc821315
-- build SQL:
SELECT 
   base."category" as "category",
   COALESCE(SUM(base."amount"),0) as "total_amount"
FROM 'data/orders.csv' as base
GROUP BY 1
ORDER BY 2 desc NULLS LAST

-- ==== source orders_rollup
-- sourceID: orders_rollup@<pkg>/multi_level.malloy
-- connection: duckdb
-- reads: orders_base@<pkg>/multi_level.malloy
-- sourceEntityId: 1c346e36efbf285074a59af152c2719d4ce7bcb9d0f0b7657801caf0320c13b3
-- compiler key: f16ff28010004bd1d26b6c3a5216d2417b23a6f8d3b723dc377db5dc6a89a7f9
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
   COUNT(1) as "category_count"
FROM __stage0 as base
-- build SQL with every other planned source built:
SELECT 
   COUNT(1) as "category_count"
FROM built.orders_base as base

-- generated files

-- ==== <pkg>/multi_level.malloy
##! experimental.persistence

source: raw_orders is duckdb.table('data/orders.csv')

// Upstream persist source: an aggregate over the base CSV.
                             
source: orders_base is raw_orders -> {
  group_by: category
  aggregate: total_amount is amount.sum()
}

// Downstream persist source: references the persist upstream `orders_base`.
// A per-unit build of `orders_rollup` alone must REFERENCE orders_base's
// materialized table (via referenceManifest) rather than recompute it live.
                               
source: orders_rollup is orders_base -> {
  aggregate: category_count is count()
}

-- ==== <pkg>/multi_level.malloy.0.materialize-build.malloy
##! experimental.persistence

import { orders_base__mat } from 'multi_level.malloy.0.materialize-level.malloy'
source: raw_orders is duckdb.table('data/orders.csv')

// Upstream persist source: an aggregate over the base CSV.
                             
source: orders_base is orders_base__mat

// Downstream persist source: references the persist upstream `orders_base`.
// A per-unit build of `orders_rollup` alone must REFERENCE orders_base's
// materialized table (via referenceManifest) rather than recompute it live.
                               
source: orders_rollup is orders_base -> {
  aggregate: category_count is count()
}

-- ==== <pkg>/multi_level.malloy.0.materialize-level.malloy
##! experimental.persistence
import { orders_base__mat__base is orders_base } from 'multi_level.malloy'

#@ persist name="orders_base"
source: orders_base__mat is orders_base__mat__base

-- ==== <pkg>/multi_level.malloy.1.materialize-level.malloy
##! experimental.persistence
import { orders_rollup__mat__base is orders_rollup } from 'multi_level.malloy.0.materialize-build.malloy'

#@ persist name="orders_rollup"
source: orders_rollup__mat is orders_rollup__mat__base

-- ==== <pkg>/multi_level.malloy.materialize.malloy
##! experimental.persistence
import { orders_base__mat } from 'multi_level.malloy.0.materialize-level.malloy'
import { orders_rollup__mat } from 'multi_level.malloy.1.materialize-level.malloy'
