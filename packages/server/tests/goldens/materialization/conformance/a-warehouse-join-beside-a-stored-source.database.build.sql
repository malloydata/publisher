-- conformance: a warehouse join beside a stored source [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source cust_b
-- sourceID: cust_b@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 820d6af004bafcff7762f225f8837cdf222b2d7dfa966299a5f66b074f48d280
-- compiler key: 820d6af004bafcff7762f225f8837cdf222b2d7dfa966299a5f66b074f48d280 (the sourceEntityId)
-- build SQL:
SELECT 
   base."id" as "id",
   base."segment" as "segment"
FROM (
  SELECT CAST(id AS BIGINT) AS id, name, segment, home_region,
         CAST(signup_date AS DATE) AS signup_date
  FROM read_csv('data/customers.csv', header=true, all_varchar=true)
) as base

-- generated files

-- ==== <pkg>/m.malloy
##! experimental { persistence }
import "raw.malloy"

                        
source: cust_b is customers_raw -> {
  select: id, segment
} extend {
  primary_key: id
}

source: orders_b is orders_raw extend {
  join_one: c is cust_b with customer_id
}

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { cust_b__mat__base is cust_b } from 'm.malloy'

#@ persist name="cust_b"
source: cust_b__mat is cust_b__mat__base
