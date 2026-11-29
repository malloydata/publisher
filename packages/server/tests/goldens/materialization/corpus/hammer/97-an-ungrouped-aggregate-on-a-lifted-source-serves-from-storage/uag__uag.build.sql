-- hammer/97-an-ungrouped-aggregate-on-a-lifted-source-serves-from-storage/uag/uag.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/uag/uag.malloy
-- connection: orders_pg
-- sourceEntityId: 0b24a07d9e9b13815d748b6717a3aa1477876823bbe8f801afa6f706e6a9e233
-- compiler key: 0b24a07d9e9b13815d748b6717a3aa1477876823bbe8f801afa6f706e6a9e233 (the sourceEntityId)
-- build SQL:
SELECT 
   base."region" as "region",
   COALESCE(SUM(base."amount"),0) as "total"
FROM public.uag_orders as base
GROUP BY 1
ORDER BY 2 desc NULLS LAST

-- generated files

-- ==== <hammer>/uag/uag.malloy
##! experimental.persistence
##! experimental.persistence

source: orders is orders_pg.table('public.uag_orders')

                                        
source: daily is orders -> {
  group_by: region
  aggregate: total is amount.sum()
}

source: shares is daily extend {
  measure: share is total.sum() / all(total.sum())
  view: by_region is { group_by: region; aggregate: share; order_by: region asc }
}

#@ persist name="uag_daily" storage=lake
source: daily__persist is daily
