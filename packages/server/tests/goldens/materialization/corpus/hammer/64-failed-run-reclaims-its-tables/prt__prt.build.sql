-- hammer/64-failed-run-reclaims-its-tables/prt/prt.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source a
-- sourceID: a@<hammer>/prt/prt.malloy
-- connection: orders_pg
-- sourceEntityId: 51580350f3f14e5eec240481a99f6ee2c0b1bc7141ee580fdbae2013db0c535e
-- compiler key: 51580350f3f14e5eec240481a99f6ee2c0b1bc7141ee580fdbae2013db0c535e (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."k" as "k",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM public.prt_orders as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."k" as "k",
   base."total" as "total"
FROM __stage0 as base

-- ==== source b
-- sourceID: b@<hammer>/prt/prt.malloy
-- connection: orders_pg
-- reads: a@<hammer>/prt/prt.malloy
-- sourceEntityId: ed305125ebcc7eeafb7115cc3751de3e8f62ae079d5c0caaf73b98def549b0d0
-- compiler key: ed305125ebcc7eeafb7115cc3751de3e8f62ae079d5c0caaf73b98def549b0d0 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."k" as "k",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM public.prt_orders as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."k" as "k",
     base."total" as "total"
  FROM __stage0 as base
)
, __stage2 AS (
  SELECT 
     COALESCE(SUM(base."total"),0) as "grand"
  FROM __stage1 as base
)
SELECT 
   base."grand" as "grand"
FROM __stage2 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     COALESCE(SUM(base."total"),0) as "grand"
  FROM built.a as base
)
SELECT 
   base."grand" as "grand"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/prt/prt.malloy.0.materialize-build.malloy
##! experimental.persistence

import { a__mat } from 'prt.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.prt_orders')

#(materialize) name="prt_a"
source: a is a__mat

#(materialize) name="prt_b"
source: b is a -> {
  aggregate: grand is total.sum()
}

-- ==== <hammer>/prt/prt.malloy.0.materialize-level.malloy
##! experimental.persistence
import { a__mat__base is a } from 'prt.malloy'

#@ persist name="prt_a"
source: a__mat is a__mat__base -> {
  select:
    k,
    total
}

-- ==== <hammer>/prt/prt.malloy.1.materialize-level.malloy
##! experimental.persistence
import { b__mat__base is b } from 'prt.malloy.0.materialize-build.malloy'

#@ persist name="prt_b"
source: b__mat is b__mat__base -> {
  select:
    grand
}

-- ==== <hammer>/prt/prt.malloy.materialize.malloy
##! experimental.persistence
import { a__mat } from 'prt.malloy.0.materialize-level.malloy'
import { b__mat } from 'prt.malloy.1.materialize-level.malloy'
