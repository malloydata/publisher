-- hammer/06-a-merge-key-must-not-match-across-tenants-on-storage/xts/xts.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source order_rows
-- sourceID: order_rows@<hammer>/xts/xts.malloy
-- connection: orders_pg
-- sourceEntityId: b1a2b61da96c25a55ffbd095304b951ce78f7a5bddcd02cff0286545b0465ff4
-- compiler key: b1a2b61da96c25a55ffbd095304b951ce78f7a5bddcd02cff0286545b0465ff4 (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_id" as "order_id",
   base."org_id" as "org_id",
   base."batch" as "batch",
   COALESCE(SUM(base."amount"),0) as "amount_total"
FROM public.xts_orders as base
GROUP BY 1,2,3
ORDER BY 4 desc NULLS LAST

-- generated files

-- ==== <hammer>/xts/xts.malloy
##! experimental.persistence
##! experimental.persistence
##! experimental.givens

given: ORG_ID :: number is 1

source: orders is orders_pg.table('public.xts_orders')

                                                                                                    
source: order_rows is orders -> {
  group_by: order_id, org_id, batch
  aggregate: amount_total is amount.sum()
} extend {
  where: org_id = $ORG_ID
}

#@ persist name="xts_rows" storage=lake refresh="incremental" watermark="batch" merge_key="order_id"
source: order_rows__persist is order_rows
