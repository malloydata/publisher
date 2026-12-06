-- fixture: persist-incremental-test: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily_orders
-- sourceID: daily_orders@<pkg>/persist_incremental_test.malloy
-- connection: duckdb
-- sourceEntityId: d75fd9173d5819472406f7a4a3e4ccaebd5fab2239bb66fd3230bb54cd328966
-- compiler key: 7af77a0318aa2c4a95edbe2cc3e12bff6e01d87f880d902c73854596b97e233f
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   base."category" as "category",
   COUNT(1) as "total_orders",
   COALESCE(SUM(base."amount"),0) as "total_revenue"
FROM 'data/orders.csv' as base
GROUP BY 1,2
ORDER BY 1 desc NULLS LAST

-- generated files

-- ==== <pkg>/persist_incremental_test.malloy
##! experimental.persistence
##! experimental.persistence

source: raw_orders is duckdb.table('data/orders.csv')

// A coherent incremental declaration: the watermark names a real output
// dimension of an orderable type. The dialect is what the gate refuses — DuckDB
// has no proven transactional delta apply — and that refusal is fatal, so this
// package is here to NOT load and to NOT publish.
                                                                           
source: daily_orders is raw_orders -> {
  group_by: order_date, category
  aggregate:
    total_orders is count()
    total_revenue is amount.sum()
}

#@ persist name="daily_orders" refresh="incremental" watermark="order_date"
source: daily_orders__persist is daily_orders
