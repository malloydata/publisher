-- fixture: persist-multi-level: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source orders_base
-- sourceID: orders_base@<pkg>/multi_level.malloy
-- connection: duckdb
-- sourceEntityId: c6756fc643fdc38144e1916f6735007ecb69c3f0b572155d03708ffd4e559b06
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
-- sourceEntityId: f0dec3a31a60769a8baea2a785262fe2866d350765e6b97669f9f7d5d86a7e6e
-- compiler key: d69be06df0f48bcfcbc8b024c1751afa62cf65ab69b02d3d0e9389ae4f86fcde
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
     COUNT(1) as "category_count"
  FROM __stage0 as base
)
SELECT 
   base."category_count" as "category_count"
FROM __stage1 as base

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

-- ==== <pkg>/multi_level.malloy.materialize.malloy
##! experimental.persistence
import { orders_base__mat__base is orders_base } from 'multi_level.malloy'
import { orders_rollup__mat__base is orders_rollup } from 'multi_level.malloy'

#@ persist name="orders_base"
source: orders_base__mat is orders_base__mat__base -> {
  select:
    category,
    total_amount
}

#@ persist name="orders_rollup"
source: orders_rollup__mat is orders_rollup__mat__base -> {
  select:
    category_count
}
