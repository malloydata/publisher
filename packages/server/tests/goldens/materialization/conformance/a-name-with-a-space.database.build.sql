-- conformance: a name with a space [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source spaced
-- sourceID: spaced@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 5af4cda2cb1755ea8666a6d3d3846c41477f2dbc3de37ef4b5618385021eb460
-- compiler key: 5af4cda2cb1755ea8666a6d3d3846c41477f2dbc3de37ef4b5618385021eb460 (the sourceEntityId)
-- build SQL:
SELECT 
   base."status" as "status",
   COALESCE(SUM(base."amount"),0) as "line total"
FROM (
  SELECT CAST(id AS BIGINT) AS id, CAST(customer_id AS BIGINT) AS customer_id,
         region, status,
         CAST(amount AS DOUBLE) AS amount, CAST(discount AS DOUBLE) AS discount,
         CAST(order_date AS DATE) AS order_date,
         CAST(created_at AS TIMESTAMP) AS created_at,
         CAST("order" AS BIGINT) AS "order"
  FROM read_csv('data/orders.csv', header=true, all_varchar=true)
) as base
GROUP BY 1
ORDER BY 2 desc NULLS LAST

-- generated files

-- ==== <pkg>/m.malloy
##! experimental { persistence }
import "raw.malloy"

                        
source: spaced is orders_raw -> {
  group_by: status
  aggregate: `line total` is amount.sum()
}

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { spaced__mat__base is spaced } from 'm.malloy'

#@ persist name="spaced"
source: spaced__mat is spaced__mat__base
