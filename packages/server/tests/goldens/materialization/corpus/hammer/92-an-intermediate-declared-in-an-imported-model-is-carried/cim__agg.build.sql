-- hammer/92-an-intermediate-declared-in-an-imported-model-is-carried/cim/agg.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source rollup
-- sourceID: rollup@<hammer>/cim/agg.malloy
-- connection: orders_pg
-- sourceEntityId: e2dd1fe6133f20b3f63ec803cb0f802956610598d592bd73f6dcb29ca808e563
-- compiler key: e2dd1fe6133f20b3f63ec803cb0f802956610598d592bd73f6dcb29ca808e563 (the sourceEntityId)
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
, __stage2 AS (
  SELECT 
     COALESCE(SUM(base."total_amount"),0) as "grand_total"
  FROM __stage1 as base
)
SELECT 
   base."grand_total" as "grand_total"
FROM __stage2 as base

-- ==== source daily
-- sourceID: daily@<hammer>/cim/base.malloy
-- connection: orders_pg
-- sourceEntityId: 8ed3be883850b9b58465ea74578eb2e85d793b47ed1f8d101a9c019f382c43f8
-- compiler key: 8ed3be883850b9b58465ea74578eb2e85d793b47ed1f8d101a9c019f382c43f8 (the sourceEntityId)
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
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount",
   base."order_count" as "order_count"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/cim/agg.malloy
##! experimental.persistence
import "base.malloy"

                            
source: rollup is daily_public -> {
  aggregate: grand_total is total_amount.sum()
}

-- ==== <hammer>/cim/agg.malloy.materialize.malloy
##! experimental.persistence
import { rollup__mat__base is rollup } from 'agg.malloy'

#@ persist name="cim_rollup"
source: rollup__mat is rollup__mat__base -> {
  select:
    grand_total
}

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

-- ==== <hammer>/cim/base.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'base.malloy'

#@ persist name="cim_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount,
    order_count
}
