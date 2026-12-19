-- hammer/104-a-stored-parent-two-imports-away-is-stacked-on/tim/c.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/tim/a.malloy
-- connection: orders_pg
-- sourceEntityId: 341bbe6525570ea3b02dec1c10cb91840627ec5da86e1fed4559dd3263271458
-- compiler key: 341bbe6525570ea3b02dec1c10cb91840627ec5da86e1fed4559dd3263271458 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.tim_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source weekly
-- sourceID: weekly@<hammer>/tim/b.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/tim/a.malloy
-- sourceEntityId: 1c7e434889b5dfccf28469e456d164ffb483be8187c9cc6a3bb7aa0b1c26be05
-- compiler key: 1c7e434889b5dfccf28469e456d164ffb483be8187c9cc6a3bb7aa0b1c26be05 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.tim_orders as base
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
     COALESCE(SUM(base."total_amount"),0) as "weekly_total"
  FROM __stage1 as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."weekly_total" as "weekly_total"
FROM __stage2 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."total_amount"),0) as "weekly_total"
  FROM built.daily as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."weekly_total" as "weekly_total"
FROM __stage0 as base

-- ==== source monthly
-- sourceID: monthly@<hammer>/tim/c.malloy
-- connection: orders_pg
-- reads: weekly@<hammer>/tim/b.malloy
-- sourceEntityId: 5906c09c0ebba4ef1ce987093b864f1366b7c282cfb3b85705197bb529357ee2
-- compiler key: 5906c09c0ebba4ef1ce987093b864f1366b7c282cfb3b85705197bb529357ee2 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.tim_orders as base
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
     COALESCE(SUM(base."total_amount"),0) as "weekly_total"
  FROM __stage1 as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage3 AS (
  SELECT 
     base."order_date" as "order_date",
     base."weekly_total" as "weekly_total"
  FROM __stage2 as base
)
, __stage4 AS (
  SELECT 
     COALESCE(SUM(base."weekly_total"),0) as "grand_total"
  FROM __stage3 as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage4 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     COALESCE(SUM(base."weekly_total"),0) as "grand_total"
  FROM built.weekly as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/tim/a.malloy.b.malloy.0.materialize-chain.malloy
##! experimental.persistence

import { daily__mat } from './a.malloy.materialize.malloy'
source: orders is orders_pg.table('public.tim_orders')

#(materialize) name="tim_daily"
source: daily is daily__mat

-- ==== <hammer>/tim/a.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'a.malloy'

#@ persist name="tim_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

-- ==== <hammer>/tim/b.malloy.0.materialize-build.malloy
##! experimental.persistence

import './a.malloy.b.malloy.0.materialize-chain.malloy'

#(materialize) name="tim_weekly"
source: weekly is daily -> {
  group_by: order_date
  aggregate: weekly_total is total_amount.sum()
}

-- ==== <hammer>/tim/b.malloy.c.malloy.0.materialize-chain.malloy
##! experimental.persistence

import { weekly__mat } from './b.malloy.materialize.malloy'
import "a.malloy"

#(materialize) name="tim_weekly"
source: weekly is weekly__mat

-- ==== <hammer>/tim/b.malloy.materialize.malloy (text 1 of 2)
##! experimental.persistence
import { daily__mat } from 'a.malloy.materialize.malloy'
import { weekly__mat__base is weekly } from 'b.malloy.0.materialize-build.malloy'

#@ persist name="tim_weekly"
source: weekly__mat is weekly__mat__base -> {
  select:
    order_date,
    weekly_total
}

-- ==== <hammer>/tim/b.malloy.materialize.malloy (text 2 of 2)
##! experimental.persistence
import { weekly__mat__base is weekly } from 'b.malloy.0.materialize-build.malloy'

#@ persist name="tim_weekly"
source: weekly__mat is weekly__mat__base -> {
  select:
    order_date,
    weekly_total
}

-- ==== <hammer>/tim/c.malloy.0.materialize-build.malloy
##! experimental.persistence

import './b.malloy.c.malloy.0.materialize-chain.malloy'

#(materialize) name="tim_monthly"
source: monthly is weekly -> {
  aggregate: grand_total is weekly_total.sum()
}

-- ==== <hammer>/tim/c.malloy.materialize.malloy
##! experimental.persistence
import { weekly__mat } from 'b.malloy.materialize.malloy'
import { monthly__mat__base is monthly } from 'c.malloy.0.materialize-build.malloy'

#@ persist name="tim_monthly"
source: monthly__mat is monthly__mat__base -> {
  select:
    grand_total
}
