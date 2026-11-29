-- conformance: split persist annotation [storage]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source split_daily
-- sourceID: split_daily@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 35c99c4e12ad2cdcfa61ed24112545dcfd2904216c718bf57a90cee803f16533
-- compiler key: 35c99c4e12ad2cdcfa61ed24112545dcfd2904216c718bf57a90cee803f16533 (the sourceEntityId)
-- build SQL:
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

-- generated files

-- ==== <pkg>/m.malloy
##! experimental.persistence
##! experimental { persistence }
import "raw.malloy"

                             
                 
source: split_daily is orders_raw -> {
  group_by: region
  aggregate: total is amount.sum()
}

#@ persist name="split_daily"
#@ storage="lake"
source: split_daily__persist is split_daily
