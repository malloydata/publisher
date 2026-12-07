-- hammer/58-shape-bounds-physical-columns/shp/shp.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/shp/shp.malloy
-- connection: orders_pg
-- sourceEntityId: f06d7eb8366cc5fd6eccf58fc87a4b4b032bb23b319e6ca3ca94a3a738c4a023
-- compiler key: f06d7eb8366cc5fd6eccf58fc87a4b4b032bb23b319e6ca3ca94a3a738c4a023 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM public.shp_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total" as "total"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/shp/shp.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'shp.malloy'

#@ persist name="shp_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total
}
