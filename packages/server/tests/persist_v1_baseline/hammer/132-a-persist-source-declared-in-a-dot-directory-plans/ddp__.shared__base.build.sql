-- hammer/132-a-persist-source-declared-in-a-dot-directory-plans/ddp/.shared/base.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source by_region
-- sourceID: by_region@<hammer>/ddp/.shared/base.malloy
-- connection: orders_pg
-- sourceEntityId: e314083fd4ef99db8901c876942383370027ce1b1110678be4aa868f9e91cfd3
-- compiler key: e314083fd4ef99db8901c876942383370027ce1b1110678be4aa868f9e91cfd3 (the sourceEntityId)
-- build SQL:
SELECT 
   base."region" as "region",
   COALESCE(SUM(base."amount"),0) as "total"
FROM public.ddp_orders as base
GROUP BY 1
ORDER BY 2 desc NULLS LAST
