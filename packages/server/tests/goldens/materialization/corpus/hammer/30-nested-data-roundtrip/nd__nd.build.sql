-- hammer/30-nested-data-roundtrip/nd/nd.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/nd/nd.malloy
-- connection: orders_pg
-- sourceEntityId: bfe6279af2a7a8841c7b2c308555775fb83ddb80d3d4a9c63d53ad21ae8f8a2d
-- compiler key: bfe6279af2a7a8841c7b2c308555775fb83ddb80d3d4a9c63d53ad21ae8f8a2d (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT
    group_set,
    base."order_date" as "order_date__0",
    CASE WHEN group_set=0 THEN
      COALESCE(SUM(base."amount"),0)
      END as "total_amount__0",
    CASE WHEN group_set=1 THEN
      base."region"
      END as "region__1",
    CASE WHEN group_set=1 THEN
      COALESCE(SUM(base."amount"),0)
      END as "region_total__1"
  FROM public.nd_orders as base
  CROSS JOIN (SELECT UNNEST(GENERATE_SERIES(0,1,1)) as group_set  ) as group_set
  GROUP BY 1,2,4
)
, __stage1 AS (
  SELECT
    "order_date__0" as "order_date",
    MAX(CASE WHEN group_set=0 THEN "total_amount__0" END) as "total_amount",
    COALESCE(LIST({
      "region": "region__1", 
      "region_total": "region_total__1"}  ORDER BY  "region__1" ASC NULLS LAST) FILTER (WHERE group_set=1),[]) as "by_region"
  FROM __stage0
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount",
   base."by_region" as "by_region"
FROM __stage1 as base

-- generated files

-- ==== <hammer>/nd/nd.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.nd_orders')

                          
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
  nest: by_region is {
    group_by: region
    aggregate: region_total is amount.sum()
    order_by: region asc
  }
}

-- ==== <hammer>/nd/nd.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'nd.malloy'

#@ persist name="nd_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount,
    by_region
}
