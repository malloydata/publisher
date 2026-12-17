-- conformance: #@ -persist readers [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source summary
-- sourceID: summary@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 2375b815017e854f15706b749efb4d263a5bc0f59e2a56b56a5e4b2ccedd16da
-- compiler key: 2375b815017e854f15706b749efb4d263a5bc0f59e2a56b56a5e4b2ccedd16da (the sourceEntityId)
-- build SQL:
SELECT 
   base."region" as "region",
   base."status" as "status",
   COALESCE(SUM(base."amount"),0) as "total"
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

-- generated files

-- ==== <pkg>/m.malloy
##! experimental { persistence }
import "raw.malloy"

                         
source: summary is orders_raw -> {
  group_by: region, status
  aggregate: total is amount.sum()
}

           
source: summary_fresh is summary extend {
  measure: grand is total.sum()
}

source: summary_fresh_rollup is summary_fresh -> {
  group_by: region
  aggregate: g is grand
}

source: summary_kept is summary extend {
  measure: grand is total.sum()
}

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { summary__mat__base is summary } from 'm.malloy'

#@ persist name="summary"
source: summary__mat is summary__mat__base
