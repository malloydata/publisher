-- conformance: multi-line annotations [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source annotated
-- sourceID: annotated@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: e6445a23f015408d62c8f05d74c67fb93f6c6445d24521d1b1d4a41fd0a4b924
-- compiler key: e6445a23f015408d62c8f05d74c67fb93f6c6445d24521d1b1d4a41fd0a4b924 (the sourceEntityId)
-- build SQL:
SELECT 
   base."region" as "region",
   DATE_TRUNC('month', base."order_date") as "order_month",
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
ORDER BY 2 desc NULLS LAST

-- generated files

-- ==== <pkg>/m.malloy
##! experimental { persistence }
## renderer_hint=table
import "raw.malloy"

#(doc) "Orders per region and month."
#(doc) "Rebuilt nightly."
                           
# dashboard
source: annotated is orders_raw -> {
  group_by:
    #(doc) "The order's region"
    # label="Region"
    region
    order_month is order_date.month
  aggregate:
    # currency
    total is amount.sum()
} extend {
  #(doc) "Total over every row"
  # currency
  # number="#,##0.00"
  measure: grand is total.sum()
}

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { annotated__mat__base is annotated } from 'm.malloy'

#@ persist name="annotated"
source: annotated__mat is annotated__mat__base
