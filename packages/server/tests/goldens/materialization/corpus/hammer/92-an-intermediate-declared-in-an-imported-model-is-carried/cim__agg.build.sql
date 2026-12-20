-- hammer/92-an-intermediate-declared-in-an-imported-model-is-carried/cim/agg.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/cim/base.malloy
-- connection: orders_pg
-- sourceEntityId: 281dd239793e0262390a5f09d0b13c651e261665400c33a446e65a0f7f013d05
-- compiler key: cf7d087d64620ff1eb2c523463c0b6628858e8050579b6f504efd253c86afeb8
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total_amount",
   COUNT(1) as "order_count"
FROM public.cim_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- ==== source rollup
-- sourceID: rollup@<hammer>/cim/agg.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/cim/base.malloy
-- sourceEntityId: 85c060ec2ef556f1206a701585a842e8c69b5be87b0295fcc4beef80dcfe1ca1
-- compiler key: a3a214c891e0ab845be62a8fa88a472b7d57a157c972a21b11ac1e7664d7949e
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount",
     COUNT(1) as "order_count"
  FROM public.cim_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."order_count" as "order_count",
     base."order_date" as "order_date",
     base."total_amount" as "total_amount"
  FROM __stage0 as base
)
SELECT 
   COALESCE(SUM(base."total_amount"),0) as "grand_total"
FROM __stage1 as base
-- build SQL with every other planned source built:
WITH __stage0 AS (
  SELECT 
     base."order_count" as "order_count",
     base."order_date" as "order_date",
     base."total_amount" as "total_amount"
  FROM built.daily as base
)
SELECT 
   COALESCE(SUM(base."total_amount"),0) as "grand_total"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/cim/agg.malloy
##! experimental.persistence
import "base.malloy"

                            
source: rollup is daily_public -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/cim/agg.malloy.0.materialize-build.malloy
##! experimental.persistence
import './base.malloy.agg.malloy.0.materialize-chain.malloy'

                            
source: rollup is daily_public -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/cim/agg.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'base.malloy.materialize.malloy'
import { rollup__mat__base is rollup } from 'agg.malloy.0.materialize-build.malloy'

#@ persist name="cim_rollup"
source: rollup__mat is rollup__mat__base

-- ==== <hammer>/cim/base.malloy
##! experimental { persistence, access_modifiers }

source: orders is orders_pg.table('public.cim_orders')

                           
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
  aggregate: order_count is count()
}

source: daily_public is daily -> { select: * } include {
  public:
    order_date
    total_amount
}

-- ==== <hammer>/cim/base.malloy.agg.malloy.0.materialize-chain.malloy
##! experimental { persistence, access_modifiers }

import { daily__mat } from './base.malloy.materialize.malloy'
source: orders is orders_pg.table('public.cim_orders')

                           
source: daily is daily__mat

source: daily_public is daily -> { select: * } include {
  public:
    order_date
    total_amount
}

-- ==== <hammer>/cim/base.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'base.malloy'

#@ persist name="cim_daily"
source: daily__mat is daily__mat__base
