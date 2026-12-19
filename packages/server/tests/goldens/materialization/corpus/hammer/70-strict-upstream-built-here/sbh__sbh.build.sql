-- hammer/70-strict-upstream-built-here/sbh/sbh.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/sbh/sbh.malloy
-- connection: orders_pg
-- sourceEntityId: 3098de9520af227e095cde6856aaadf95c5d25a0e9a962aeb0cccb4e356bbca6
-- compiler key: 7c769a2988ad1793356217858a2327168a9e194d6910cc598174fc4ce0273b93
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total_amount"
FROM public.sbh_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- ==== source rollup
-- sourceID: rollup@<hammer>/sbh/sbh.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/sbh/sbh.malloy
-- sourceEntityId: 73483314ffc7a3cc8074826508b6e43f370e508b91a7fa7b8bf97e0e3e562f1c
-- compiler key: c632e21d38920afa8a6eca2dfc9c690dd369087a28e1c7d670f80bb4b1a33148
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.sbh_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   COALESCE(SUM(base."total_amount"),0) as "grand_total"
FROM __stage0 as base
-- build SQL with every other planned source built:
SELECT 
   COALESCE(SUM(base."total_amount"),0) as "grand_total"
FROM built.daily as base

-- generated files

-- ==== <hammer>/sbh/sbh.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.sbh_orders')

                           
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}

                            
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/sbh/sbh.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'sbh.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.sbh_orders')

                           
source: daily is daily__mat

                            
source: rollup is daily -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/sbh/sbh.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'sbh.malloy'

#@ persist name="sbh_daily"
source: daily__mat is daily__mat__base

-- ==== <hammer>/sbh/sbh.malloy.1.materialize-level.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'sbh.malloy.0.materialize-build.malloy'

#@ persist name="sbh_rollup"
source: rollup__mat is rollup__mat__base

-- ==== <hammer>/sbh/sbh.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'sbh.malloy.0.materialize-level.malloy'
import { rollup__mat } from 'sbh.malloy.1.materialize-level.malloy'
