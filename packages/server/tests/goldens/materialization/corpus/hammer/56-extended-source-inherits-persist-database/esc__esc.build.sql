-- hammer/56-extended-source-inherits-persist-database/esc/esc.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/esc/esc.malloy
-- connection: orders_pg
-- sourceEntityId: cca41dbf6d0f0b9aface3cd2d1995416d4867fcebae6acede78e1d2622658bc6
-- compiler key: cca41dbf6d0f0b9aface3cd2d1995416d4867fcebae6acede78e1d2622658bc6 (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total_amount",
   COUNT(1) as "num_orders"
FROM public.esc_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- generated files

-- ==== <hammer>/esc/esc.malloy
##! experimental.persistence
##! experimental.persistence

source: orders is orders_pg.table('public.esc_orders')

                           
source: daily is orders -> {
  group_by: order_date
  aggregate:
    total_amount is amount.sum()
    num_orders is count()
}

source: daily_with_avg is daily extend {
  dimension: avg_order_value is total_amount / num_orders
}

#@ persist name="esc_daily"
source: daily__persist is daily
