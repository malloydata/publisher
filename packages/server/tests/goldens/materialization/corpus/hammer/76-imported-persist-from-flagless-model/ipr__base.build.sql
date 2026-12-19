-- hammer/76-imported-persist-from-flagless-model/ipr/base.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/ipr/base.malloy
-- connection: orders_pg
-- sourceEntityId: 130fca9609f8361054887c448bafe21882c87686483ec6c376398c5a501e1b99
-- compiler key: 130fca9609f8361054887c448bafe21882c87686483ec6c376398c5a501e1b99 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.ipr_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source report
-- sourceID: report@<hammer>/ipr/base.malloy
-- connection: orders_pg
-- sourceEntityId: 5e88292a269df337ea8b98cbcc8573169acc9688213dd449b2b83aa1d898a840
-- compiler key: 5e88292a269df337ea8b98cbcc8573169acc9688213dd449b2b83aa1d898a840 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.ipr_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     COUNT(1) as "day_count",
     COALESCE(SUM(base."total_amount"),0) as "grand_total"
  FROM __stage0 as base
)
SELECT 
   base."day_count" as "day_count",
   base."grand_total" as "grand_total"
FROM __stage1 as base

-- generated files

-- ==== <hammer>/ipr/base.malloy
source: orders is orders_pg.table('public.ipr_orders')

#(materialize) name="ipr_daily"
source: daily is orders -> {
  group_by: order_date
  aggregate: total_amount is amount.sum()
}

           
source: daily_route is daily extend {
  dimension: doubled is total_amount * 2
}

#(materialize) name="ipr_report"
source: report is daily_route -> {
  aggregate:
    day_count is count()
    grand_total is total_amount.sum()
}

-- ==== <hammer>/ipr/base.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'base.malloy'
import { report__mat__base is report } from 'base.malloy'

#@ persist name="ipr_daily"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount
}

#@ persist name="ipr_report"
source: report__mat is report__mat__base -> {
  select:
    day_count,
    grand_total
}
