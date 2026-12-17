-- conformance: persist on a raw SQL source [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source raw_direct
-- sourceID: raw_direct@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 1e1f98e3727ab4f0ce7de85d34d4f237f7a11123dd46e7b8a969abec8bbe672e
-- compiler key: 1e1f98e3727ab4f0ce7de85d34d4f237f7a11123dd46e7b8a969abec8bbe672e (the sourceEntityId)
-- build SQL:
SELECT region, CAST(amount AS DOUBLE) AS amount
  FROM read_csv('data/orders.csv', header=true, all_varchar=true)

-- generated files

-- ==== <pkg>/m.malloy
##! experimental { persistence }

                            
source: raw_direct is duckdb.sql("""
  SELECT region, CAST(amount AS DOUBLE) AS amount
  FROM read_csv('data/orders.csv', header=true, all_varchar=true)
""") extend {
  measure: total is amount.sum()
}

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { raw_direct__mat__base is raw_direct } from 'm.malloy'

#@ persist name="raw_direct"
source: raw_direct__mat is raw_direct__mat__base
