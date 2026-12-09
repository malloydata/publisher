-- conformance: persisted view over a persisted source [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source pv_base
-- sourceID: pv_base@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: cca1df00b9373e067e5ea94d46dc1396e1ca1d6841cf3b625670efbda19b4da2
-- compiler key: cca1df00b9373e067e5ea94d46dc1396e1ca1d6841cf3b625670efbda19b4da2 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."id" as "id",
     base."region" as "region",
     base."status" as "status",
     base."amount" as "amount"
  FROM (
    SELECT CAST(id AS BIGINT) AS id, CAST(customer_id AS BIGINT) AS customer_id,
           region, status,
           CAST(amount AS DOUBLE) AS amount, CAST(discount AS DOUBLE) AS discount,
           CAST(order_date AS DATE) AS order_date,
           CAST(created_at AS TIMESTAMP) AS created_at,
           CAST("order" AS BIGINT) AS "order"
    FROM read_csv('data/orders.csv', header=true, all_varchar=true)
  ) as base
)
SELECT 
   base."id" as "id",
   base."region" as "region",
   base."status" as "status",
   base."amount" as "amount"
FROM __stage0 as base

-- ==== source pv_base__by_region__view
-- sourceID: pv_base__by_region__view@<pkg>/m.malloy.persist-view.malloy
-- connection: duckdb
-- reads: pv_base@<pkg>/m.malloy
-- sourceEntityId: a634b528cb34b67c79aaa476de57cdfa5f64b1c47abd877843a927606a776a4b
-- compiler key: a634b528cb34b67c79aaa476de57cdfa5f64b1c47abd877843a927606a776a4b (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."id" as "id",
     base."region" as "region",
     base."status" as "status",
     base."amount" as "amount"
  FROM (
    SELECT CAST(id AS BIGINT) AS id, CAST(customer_id AS BIGINT) AS customer_id,
           region, status,
           CAST(amount AS DOUBLE) AS amount, CAST(discount AS DOUBLE) AS discount,
           CAST(order_date AS DATE) AS order_date,
           CAST(created_at AS TIMESTAMP) AS created_at,
           CAST("order" AS BIGINT) AS "order"
    FROM read_csv('data/orders.csv', header=true, all_varchar=true)
  ) as base
)
SELECT 
   base."region" as "region",
   COALESCE(SUM(base."amount"),0) as "total"
FROM __stage0 as base
GROUP BY 1
ORDER BY 2 desc NULLS LAST

-- generated files

-- ==== <pkg>/m.malloy
##! experimental { persistence }
import "raw.malloy"

                         
source: pv_base is orders_raw -> {
  select: id, region, status, amount
} extend {
  measure: total is amount.sum()
  #(materialize) name="pv_base_by_region"
  view: by_region is { group_by: region; aggregate: total }
}

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { pv_base__mat__base is pv_base } from 'm.malloy'

#@ persist name="pv_base"
source: pv_base__mat is pv_base__mat__base -> {
  select:
    id,
    region,
    status,
    amount
}

-- ==== <pkg>/m.malloy.persist-view.malloy (text 1 of 2)
##! experimental.persistence
import { pv_base__pv_base is pv_base } from "m.malloy"

#@ persist name="pv_base_by_region"
source: pv_base__by_region__view is pv_base__pv_base -> by_region

-- ==== <pkg>/m.malloy.persist-view.malloy (text 2 of 2)
##! experimental.persistence
import { pv_base__pv_base is pv_base } from "m.malloy.pv_base.rollup-stored-base.malloy"

#@ persist name="pv_base_by_region"
source: pv_base__by_region__view is pv_base__pv_base -> by_region

-- ==== <pkg>/m.malloy.pv_base.rollup-stored-base.malloy
##! experimental { persistence }
import { pv_base__mat } from 'm.malloy.materialize.malloy'
import "raw.malloy"

                         
source: pv_base is pv_base__mat extend {
  measure: total is amount.sum()
  #(materialize) name="pv_base_by_region"
  view: by_region is { group_by: region; aggregate: total }
}
