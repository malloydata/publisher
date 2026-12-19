-- hammer/114-a-chained-build-reads-its-own-intermediate-not-a-same-named-stored-source/chsh/report.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source mid
-- sourceID: mid@<hammer>/chsh/other.malloy
-- connection: orders_pg
-- sourceEntityId: 742bdac8eb59da13113ea94d5e49488ce79d67718c6006bbce9ff78bfb37657e
-- compiler key: 742bdac8eb59da13113ea94d5e49488ce79d67718c6006bbce9ff78bfb37657e (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     max(base."amount") as "v"
  FROM public.chsh_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."v" as "v"
FROM __stage0 as base

-- ==== source daily
-- sourceID: daily@<hammer>/chsh/report.malloy
-- connection: orders_pg
-- sourceEntityId: 7bfeac46a3495590da0e70a6f6ccf6e9ad36648ac10035223d32c382d82ab088
-- compiler key: 7bfeac46a3495590da0e70a6f6ccf6e9ad36648ac10035223d32c382d82ab088 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.chsh_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source rollup
-- sourceID: rollup@<hammer>/chsh/report.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/chsh/report.malloy
-- sourceEntityId: 626638a7f6636b13a3c86ac0426ea62d8c90a76e6c28379fba83fb12688fa3be
-- compiler key: 626638a7f6636b13a3c86ac0426ea62d8c90a76e6c28379fba83fb12688fa3be (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.chsh_orders as base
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
     base."order_date" as "order_date",
     COALESCE(SUM(base."total_amount"),0) as "v"
  FROM __stage1 as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage3 AS (
  SELECT 
     COALESCE(SUM(base."v"),0) as "grand_total"
  FROM __stage2 as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage3 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."total_amount"),0) as "v"
  FROM built.daily as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     COALESCE(SUM(base."v"),0) as "grand_total"
  FROM __stage0 as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage1 as base

-- generated files

-- ==== <hammer>/chsh/other.malloy.materialize.malloy
##! experimental.persistence
import { mid__mat__base is mid } from 'other.malloy'

#@ persist name="chsh_other_mid"
source: mid__mat is mid__mat__base -> {
  select:
    order_date,
    v
}

-- ==== <hammer>/chsh/report.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'report.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.chsh_orders')

#(materialize) name="chsh_daily"
source: daily is daily__mat

source: mid is daily -> {
  group_by: order_date
  aggregate: v is total_amount.sum()
}

#(materialize) name="chsh_rollup"
source: rollup is mid -> {
  aggregate: grand_total is v.sum()
}

-- ==== <hammer>/chsh/report.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'report.malloy'

#@ persist name="chsh_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

-- ==== <hammer>/chsh/report.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'report.malloy.0.materialize-build.malloy'

#@ persist name="chsh_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}

-- ==== <hammer>/chsh/report.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'report.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'report.malloy.1.materialize-level.malloy'
