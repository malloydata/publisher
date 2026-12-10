-- hammer/67-host-binding-of-unplanned-source/hbd/hbd.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source all_rows
-- sourceID: all_rows@<hammer>/hbd/hbd.malloy
-- connection: orders_pg
-- sourceEntityId: ea378584daf97db8d421b922d5fabfbf4a246508c45539b66b959a716e28020b
-- compiler key: ea378584daf97db8d421b922d5fabfbf4a246508c45539b66b959a716e28020b (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_id" as "order_id",
     base."region" as "region",
     base."amount" as "amount"
  FROM public.hbd_orders as base
)
SELECT 
   base."order_id" as "order_id",
   base."region" as "region",
   base."amount" as "amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/hbd/hbd.malloy.materialize.malloy
##! experimental.persistence
import { all_rows__mat__base is all_rows } from 'hbd.malloy'

#@ persist name="hbd_all"
source: all_rows__mat is all_rows__mat__base -> {
  select:
    order_id,
    region,
    amount
}
