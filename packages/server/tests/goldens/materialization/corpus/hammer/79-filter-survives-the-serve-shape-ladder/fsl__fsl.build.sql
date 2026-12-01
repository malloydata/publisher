-- hammer/79-filter-survives-the-serve-shape-ladder/fsl/fsl.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source orders
-- sourceID: orders@<hammer>/fsl/fsl.malloy
-- connection: orders_pg
-- sourceEntityId: 2159477a020fce53d51a2efc1d30adddc219504dfcec0dfd194a2121810995b4
-- compiler key: 2159477a020fce53d51a2efc1d30adddc219504dfcec0dfd194a2121810995b4 (the sourceEntityId)
-- build SQL:
SELECT order_id, amount, region_id FROM public.fsl_orders

-- generated files

-- ==== <hammer>/fsl/fsl.malloy
##! experimental.persistence
##! experimental.persistence

source: regions is orders_pg.table('public.fsl_regions')

                                         
source: orders is orders_pg.sql('SELECT order_id, amount, region_id FROM public.fsl_orders') extend {
  where: amount >= 100

  join_one: regions on region_id = regions.region_id
  view: by_region is {
    group_by: regions.region_name
    aggregate: total is amount.sum()
    order_by: region_name asc
  }
}

#@ persist name="fsl_orders" storage=lake
source: orders__persist is orders
