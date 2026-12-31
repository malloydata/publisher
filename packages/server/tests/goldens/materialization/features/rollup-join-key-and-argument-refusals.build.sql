-- feature: rollup join key and argument refusals: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source lines__rollup__order_id__906dde44
-- sourceID: lines__rollup__order_id__906dde44@<pkg>/m.malloy.preaggregate.malloy
-- connection: duckdb
-- sourceEntityId: 3337cba636973c4808122aae6f724c359c96796dc5bba96802fa9b76c1991dcc
-- compiler key: ea7a32eb791f5d5e237d80571b0bd0dbde9460cd58ea650ba82d2045d4fabc91
-- build SQL:
SELECT 
   base."order_id" as "order_id",
   COALESCE(SUM(base."qty"),0) as "qty_total__partial"
FROM (
  SELECT CAST(line_id AS BIGINT) AS line_id, CAST(order_id AS BIGINT) AS order_id,
         sku, CAST(qty AS BIGINT) AS qty
  FROM read_csv('data/lines.csv', header=true, all_varchar=true)
) as base
GROUP BY 1
ORDER BY 2 desc NULLS LAST

-- ==== source lines_in__rollup__order_id__167673e5
-- sourceID: lines_in__rollup__order_id__167673e5@<pkg>/m.malloy.preaggregate.malloy
-- connection: duckdb
-- sourceEntityId: 15b408dd3c121aa3fbb14ad1710468610cea374ed05b6c0eb2d333db23692e3c
-- compiler key: 56e862e449ad426465cdf0ee8f2ef79b6a254c58c2301d0265ae60ebf453c1c0
-- build SQL:
SELECT 
   base."order_id" as "order_id",
   COALESCE(SUM(base."qty"),0) as "qty_total__partial"
FROM (
  SELECT CAST(line_id AS BIGINT) AS line_id, CAST(order_id AS BIGINT) AS order_id,
         sku, CAST(qty AS BIGINT) AS qty
  FROM read_csv('data/lines.csv', header=true, all_varchar=true)
) as base
WHERE base."sku"='sku-1'
GROUP BY 1
ORDER BY 2 desc NULLS LAST

-- generated files

-- ==== <pkg>/m.malloy.preaggregate.malloy
##! experimental.persistence
import { lines__rollup_base is lines } from "m.malloy"
import { lines_in__rollup_base is lines_in } from "m.malloy"

#@ persist
source: lines__rollup__order_id__906dde44 is lines__rollup_base -> {
  group_by:
    order_id
  aggregate:
    qty_total__partial is qty.sum()
}

#@ persist
source: lines_in__rollup__order_id__167673e5 is lines_in__rollup_base -> {
  group_by:
    order_id
  aggregate:
    qty_total__partial is qty.sum()
}
