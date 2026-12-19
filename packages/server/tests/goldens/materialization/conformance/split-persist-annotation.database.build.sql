-- conformance: split persist annotation [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source split_daily
-- sourceID: split_daily@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 09f64f2baf7771d31d2a507ee84c592fa7b73dd950f6b515f995edbe3fee3b68
-- compiler key: 09f64f2baf7771d31d2a507ee84c592fa7b73dd950f6b515f995edbe3fee3b68 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region" as "region",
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
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."region" as "region",
   base."total" as "total"
FROM __stage0 as base

-- generated files

-- ==== <pkg>/m.malloy
##! experimental { persistence }
import "raw.malloy"

#(materialize)
                     
source: split_daily is orders_raw -> {
  group_by: region
  aggregate: total is amount.sum()
}

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { split_daily__mat__base is split_daily } from 'm.malloy'

#@ persist name="split_daily"
source: split_daily__mat is split_daily__mat__base -> {
  select:
    region,
    total
}
