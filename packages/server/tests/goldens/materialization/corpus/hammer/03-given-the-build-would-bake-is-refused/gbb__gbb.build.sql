-- hammer/03-given-the-build-would-bake-is-refused/gbb/gbb.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source orders
-- sourceID: orders@<hammer>/gbb/gbb.malloy
-- connection: orders_pg
-- sourceEntityId: 953e6c57d7eac2856e76ef9376dc9081cbcb55f91aa7eaf255d1c37a0247d0fc
-- compiler key: 00754065a21f6b226d1b59b24e1e2b58517bc8b9cea5c6720ee51b205ae2712b
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."order_id" as "order_id",
     base."org_id" as "org_id"
  FROM (SELECT order_id, org_id, amount FROM public.gbb_orders) as base
  WHERE base."org_id"=1
)
SELECT 
   base."amount" as "amount",
   base."order_id" as "order_id",
   base."org_id" as "org_id"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/gbb/gbb.malloy.materialize.malloy
##! experimental.persistence
import { orders__mat__base is orders } from 'gbb.malloy'

#@ persist name="gbb_orders_t"
source: orders__mat is orders__mat__base -> {
  select:
    amount,
    order_id,
    org_id
}
