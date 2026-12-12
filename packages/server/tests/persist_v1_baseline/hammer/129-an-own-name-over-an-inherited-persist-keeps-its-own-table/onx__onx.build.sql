-- hammer/129-an-own-name-over-an-inherited-persist-keeps-its-own-table/onx/onx.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source z_daily
-- sourceID: z_daily@<hammer>/onx/onx.malloy
-- connection: orders_pg
-- sourceEntityId: 79429f9e70eec112a3557fb48c642abb9f72202b0b25e95210ac406f00b2a5bc
-- compiler key: 79429f9e70eec112a3557fb48c642abb9f72202b0b25e95210ac406f00b2a5bc (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total"
FROM public.onx_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- ==== source a_daily
-- sourceID: a_daily@<hammer>/onx/onx.malloy
-- connection: orders_pg
-- sourceEntityId: 79429f9e70eec112a3557fb48c642abb9f72202b0b25e95210ac406f00b2a5bc
-- compiler key: 79429f9e70eec112a3557fb48c642abb9f72202b0b25e95210ac406f00b2a5bc (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total"
FROM public.onx_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST

-- ==== source named
-- sourceID: named@<hammer>/onx/onx.malloy
-- connection: orders_pg
-- sourceEntityId: ef97927677a2ebbc7880fb96a8bd76de728a4f8a8ec784108fc1c9c6110089c8
-- compiler key: 79429f9e70eec112a3557fb48c642abb9f72202b0b25e95210ac406f00b2a5bc
-- build SQL:
SELECT 
   base."order_date" as "order_date",
   COALESCE(SUM(base."amount"),0) as "total"
FROM public.onx_orders as base
GROUP BY 1
ORDER BY 1 desc NULLS LAST
