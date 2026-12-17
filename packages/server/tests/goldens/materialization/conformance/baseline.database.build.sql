-- conformance: baseline [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: b5f87ec0aa79359dd819028840930acbc84c500ea8364a54bb7f54c323188829
-- compiler key: b5f87ec0aa79359dd819028840930acbc84c500ea8364a54bb7f54c323188829 (the sourceEntityId)
-- build SQL:
SELECT 
   base."region" as "region",
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total",
   COUNT(1) as "n"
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
ORDER BY 2 desc NULLS LAST

-- generated files

-- ==== <pkg>/m.malloy
##! experimental { persistence }
import "raw.malloy"

                       
source: daily is orders_raw -> {
  group_by: region, order_date
  aggregate: total is amount.sum(), n is count()
} extend {
  dimension: big is total > 300
  measure: grand is total.sum()
  view: by_region is { group_by: region; aggregate: grand }
}

source: daily_ext is daily extend {
  measure: avg_total is total.avg()
}

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'm.malloy'

#@ persist name="daily"
source: daily__mat is daily__mat__base
