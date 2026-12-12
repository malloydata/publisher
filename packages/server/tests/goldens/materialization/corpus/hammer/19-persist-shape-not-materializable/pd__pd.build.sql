-- hammer/19-persist-shape-not-materializable/pd/pd.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source high_value
-- sourceID: high_value@<hammer>/pd/pd.malloy
-- connection: orders_pg
-- sourceEntityId: 72a9288e167b052a716c54487991bbe273dd6bf4000ef8e0eff73fe7e238027c
-- compiler key: 72a9288e167b052a716c54487991bbe273dd6bf4000ef8e0eff73fe7e238027c (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_id" as "order_id",
   base."order_date" as "order_date",
   base."amount" as "amount"
FROM public.pd_orders as base
WHERE base."amount">=100

-- generated files

-- ==== <hammer>/pd/pd.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.pd_orders')

                               
source: high_value is orders extend {
  where: amount >= 100
}

-- ==== <hammer>/pd/pd.malloy.materialize.malloy
##! experimental.persistence
import { high_value__mat__base is high_value } from 'pd.malloy'

#@ persist name="pd_high_value"
source: high_value__mat is high_value__mat__base -> {
  select:
    order_id,
    order_date,
    amount
}
