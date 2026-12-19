-- hammer/100-an-unused-join-to-an-unsupplied-persisted-source-does-not-refuse/ujp/ujp.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source counts
-- sourceID: counts@<hammer>/ujp/ujp.malloy
-- connection: orders_pg
-- sourceEntityId: 9eb8c9305d03ed0882465bbad9cb9e5f73afb345d19747001537bf91955b1e2d
-- compiler key: 9eb8c9305d03ed0882465bbad9cb9e5f73afb345d19747001537bf91955b1e2d (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COUNT(1) as "order_count"
  FROM public.ujp_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."order_count" as "order_count"
FROM __stage0 as base

-- ==== source daily
-- sourceID: daily@<hammer>/ujp/ujp.malloy
-- connection: orders_pg
-- sourceEntityId: b14cace58d9026a235dad2cf6fbe7b7da399fd3b3ec8a38151084acc7bd6584d
-- compiler key: b14cace58d9026a235dad2cf6fbe7b7da399fd3b3ec8a38151084acc7bd6584d (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.ujp_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/ujp/ujp.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/ujp/ujp.malloy
-- sourceEntityId: b20a505398089197bbafad2357b8b4ca2a756e8a1b9f5da2833454916db926e2
-- compiler key: b20a505398089197bbafad2357b8b4ca2a756e8a1b9f5da2833454916db926e2 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.ujp_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."order_date" as "order_date",
     base."total_amount" as "total_amount"
  FROM __stage0 as base
)
, __stage2 AS (
  SELECT 
     COALESCE(SUM(base."total_amount"),0) as "grand_total"
  FROM __stage1 as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage2 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     COALESCE(SUM(base."total_amount"),0) as "grand_total"
  FROM built.daily as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/ujp/ujp.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'ujp.malloy.0.materialize-level.malloy'
import { counts__mat } from 'ujp.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.ujp_orders')

#(materialize) name="ujp_counts"
source: counts is counts__mat

#(materialize) name="ujp_daily"
source: daily is daily__mat

source: daily_c is daily extend {
  join_one: c is counts on order_date = c.order_date
}

#(materialize) name="ujp_rollup"
source: rollup is daily_c -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/ujp/ujp.malloy.0.materialize-level.malloy
##! experimental.persistence
import { counts__mat__base is counts } from 'ujp.malloy'
import { daily__mat__base is daily } from 'ujp.malloy'

#@ persist name="ujp_counts"
source: counts__mat is counts__mat__base -> {
  select:
    order_date,
    order_count
}

#@ persist name="ujp_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

-- ==== <hammer>/ujp/ujp.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'ujp.malloy.0.materialize-build.malloy'

#@ persist name="ujp_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}

-- ==== <hammer>/ujp/ujp.malloy.materialize.malloy
##! experimental.persistence
import { counts__mat, daily__mat } from 'ujp.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'ujp.malloy.1.materialize-level.malloy'
