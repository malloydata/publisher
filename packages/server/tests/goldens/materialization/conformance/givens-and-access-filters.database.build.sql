-- conformance: givens and access filters [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source gated
-- sourceID: gated@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: cb77f7c98a8b02c55921bb7ea7bc0d3b87292e18f143b208389533c99553f793
-- compiler key: d85de419c736aa41fb820143a70cafcec6220a22de6700025fbf8d828ad51f39
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."id" as "id",
     base."region" as "region",
     base."status" as "status",
     base."amount" as "amount"
  FROM 'data/orders_raw.parquet' as base
)
SELECT 
   base."id" as "id",
   base."region" as "region",
   base."status" as "status",
   base."amount" as "amount"
FROM __stage0 as base

-- ==== source scoped
-- sourceID: scoped@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: f8bd38c3b9e4c7606b73be25e9a1cd0b6553054371dd235e40cc9d4ed9241e6f
-- compiler key: 2913955eb359c911130b882adbef4166f834aacdf33a7edccf1b1169d5c685da
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."id" as "id",
     base."region" as "region",
     base."status" as "status",
     base."amount" as "amount",
     base."order_date" as "order_date"
  FROM 'data/orders_raw.parquet' as base
)
SELECT 
   base."id" as "id",
   base."region" as "region",
   base."status" as "status",
   base."amount" as "amount",
   base."order_date" as "order_date"
FROM __stage0 as base
WHERE true

-- generated files

-- ==== <pkg>/m.malloy.0.materialize-build.malloy
##! experimental { persistence givens }
import "raw.malloy"

given: REGION :: string is 'north'
given: REGIONS :: string[]

#(materialize) name="scoped"
source: scoped is orders_raw -> {
  select: id, region, status, amount, order_date
} extend {
  where: true
  measure: total is amount.sum()
}

#(access_filter) region in $REGIONS
source: gated_ext is scoped extend {}

#(access_filter) region in $REGIONS
#(materialize) name="gated"
source: gated is orders_raw -> {
  select: id, region, status, amount
} extend {
  measure: total is amount.sum()
}

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental { persistence givens }
import { gated__mat__base is gated } from 'm.malloy'
import { scoped__mat__base is scoped } from 'm.malloy.0.materialize-build.malloy'
import { REGION } from 'm.malloy'

#@ persist name="gated"
source: gated__mat is gated__mat__base -> {
  select:
    id,
    region,
    status,
    amount
}

#@ persist name="scoped"
source: scoped__mat is scoped__mat__base -> {
  select:
    id,
    region,
    status,
    amount,
    order_date
} extend {
  where: region = $REGION
}
