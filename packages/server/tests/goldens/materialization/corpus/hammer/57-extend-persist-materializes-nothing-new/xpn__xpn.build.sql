-- hammer/57-extend-persist-materializes-nothing-new/xpn/xpn.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/xpn/xpn.malloy
-- connection: orders_pg
-- sourceEntityId: e84b26969168986722402b41920a75e8e5ebaac137ea9ff9d571ab9e2b61dc25
-- compiler key: bd29f84b198b7058b58a1cbef4774d845588da858e70d57921ee712eb72c23a4
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total_amount",
   COUNT(1) as "num_orders"
FROM public.xpn_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- ==== source daily_with_avg
-- sourceID: daily_with_avg@<hammer>/xpn/xpn.malloy
-- connection: orders_pg
-- sourceEntityId: e8777b58c3b9465d3179acbac66f199f1b7a90740222b2c4dd9ac0afcab97e77
-- compiler key: bd29f84b198b7058b58a1cbef4774d845588da858e70d57921ee712eb72c23a4
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total_amount",
   COUNT(1) as "num_orders"
FROM public.xpn_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- generated files

-- ==== <hammer>/xpn/xpn.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.xpn_orders')

                           
source: daily is orders -> {
  group_by: order_date
  aggregate:
    total_amount is amount.sum()
    num_orders is count()
}

                                    
source: daily_with_avg is daily extend {
  dimension: avg_order_value is total_amount / num_orders
}

-- ==== <hammer>/xpn/xpn.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'xpn.malloy'
import { daily_with_avg__mat__base is daily_with_avg } from 'xpn.malloy'

#@ persist name="daily_tbl"
source: daily__mat is daily__mat__base

#@ persist name="daily_with_avg_tbl"
source: daily_with_avg__mat is daily_with_avg__mat__base
