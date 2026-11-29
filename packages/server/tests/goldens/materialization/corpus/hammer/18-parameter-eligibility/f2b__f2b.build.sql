-- hammer/18-parameter-eligibility/f2b/f2b.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source high_value_daily
-- sourceID: high_value_daily@<hammer>/f2b/f2b.malloy
-- connection: orders_pg
-- sourceEntityId: 2366a624d0cf11ca69e0a782e347b8963aacba4a638baa46c8260dc49a8beb02
-- compiler key: 2366a624d0cf11ca69e0a782e347b8963aacba4a638baa46c8260dc49a8beb02 (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total"
FROM public.f2b_orders as base
WHERE base."amount">=100
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- generated files

-- ==== <hammer>/f2b/f2b.malloy
##! experimental.persistence
##! experimental.persistence
##! experimental.parameters

source: orders is orders_pg.table('public.f2b_orders')

source: high_value(min_amount::number) is orders extend {
  where: amount >= min_amount
}

                                                   
source: high_value_daily is high_value(min_amount is 100) -> {
  group_by: order_date
  aggregate: total is amount.sum()
}

#@ persist name="f2b_high_value_daily" storage=lake
source: high_value_daily__persist is high_value_daily
