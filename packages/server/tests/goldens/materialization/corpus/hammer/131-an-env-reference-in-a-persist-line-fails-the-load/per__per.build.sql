-- hammer/131-an-env-reference-in-a-persist-line-fails-the-load/per/per.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source by_region
-- sourceID: by_region@<hammer>/per/per.malloy
-- connection: orders_pg
-- sourceEntityId: 769ecc398b251dce5a79d118e9b112412fd7b441f5b5b3fcf8906ecdfbbbffc2
-- compiler key: 769ecc398b251dce5a79d118e9b112412fd7b441f5b5b3fcf8906ecdfbbbffc2 (the sourceEntityId)
-- build SQL:
SELECT 
   base."region" as "region"
FROM public.per_orders as base
GROUP BY 1
ORDER BY 1 asc NULLS LAST

-- generated files

-- ==== <hammer>/per/per.malloy
##! experimental.persistence
##! experimental.persistence

source: orders is orders_pg.table('public.per_orders')

                                   
source: by_region is orders -> { group_by: region }

#@ persist name=@env.PER_TABLE_NAME
source: by_region__persist is by_region
