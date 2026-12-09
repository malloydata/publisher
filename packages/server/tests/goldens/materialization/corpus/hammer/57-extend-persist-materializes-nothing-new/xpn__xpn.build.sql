-- hammer/57-extend-persist-materializes-nothing-new/xpn/xpn.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/xpn/xpn.malloy
-- connection: orders_pg
-- sourceEntityId: 63db49bfb4887bf6f7c7d52cbe87b26a4101dc2bfbc8923de64782fefbc87825
-- compiler key: 63db49bfb4887bf6f7c7d52cbe87b26a4101dc2bfbc8923de64782fefbc87825 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount",
     COUNT(1) as "num_orders"
  FROM public.xpn_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount",
   base."num_orders" as "num_orders"
FROM __stage0 as base

-- ==== source daily_with_avg
-- sourceID: daily_with_avg@<hammer>/xpn/xpn.malloy
-- connection: orders_pg
-- reads: daily@<hammer>/xpn/xpn.malloy
-- sourceEntityId: 10af0a689ab1d33fa267edccfee9b38f232a481a836609bdfba15e481a9dc305
-- compiler key: 10af0a689ab1d33fa267edccfee9b38f232a481a836609bdfba15e481a9dc305 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount",
     COUNT(1) as "num_orders"
  FROM public.xpn_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
, __stage1 AS (
  SELECT 
     base."order_date" as "order_date",
     base."total_amount" as "total_amount",
     base."num_orders" as "num_orders"
  FROM __stage0 as base
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount",
   base."num_orders" as "num_orders",
   base."total_amount"*1.0/base."num_orders" as "avg_order_value"
FROM __stage1 as base
-- build SQL with every other planned source built:
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount",
   base."num_orders" as "num_orders",
   base."total_amount"*1.0/base."num_orders" as "avg_order_value"
FROM built.daily as base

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

-- ==== <hammer>/xpn/xpn.malloy.0.materialize-build.malloy
##! experimental.persistence

import { daily__mat } from 'xpn.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.xpn_orders')

                           
source: daily is daily__mat

                                    
source: daily_with_avg is daily extend {
  dimension: avg_order_value is total_amount / num_orders
}

-- ==== <hammer>/xpn/xpn.malloy.0.materialize-level.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'xpn.malloy'

#@ persist name="daily_tbl"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total_amount,
    num_orders
}

-- ==== <hammer>/xpn/xpn.malloy.1.materialize-level.malloy
##! experimental.persistence
import { daily_with_avg__mat__base is daily_with_avg } from 'xpn.malloy.0.materialize-build.malloy'

#@ persist name="daily_with_avg_tbl"
source: daily_with_avg__mat is daily_with_avg__mat__base -> {
  select:
    order_date,
    total_amount,
    num_orders,
    avg_order_value
}

-- ==== <hammer>/xpn/xpn.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat } from 'xpn.malloy.0.materialize-level.malloy'
import { daily_with_avg__mat } from 'xpn.malloy.1.materialize-level.malloy'
