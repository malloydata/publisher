-- hammer/129-an-own-name-over-an-inherited-persist-keeps-its-own-table/onx/onx.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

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

-- generated files

-- ==== <hammer>/onx/onx.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.onx_orders')

          
source: z_daily is orders -> {
  group_by: order_date
  aggregate: total is amount.sum()
}

source: a_daily is z_daily extend {
  dimension: big is total > 100
}

                   
source: named is z_daily extend {
  dimension: doubled is total * 2
}

-- ==== <hammer>/onx/onx.malloy.materialize.malloy
##! experimental.persistence
import { named__mat__base is named } from 'onx.malloy'
import { z_daily__mat__base is z_daily } from 'onx.malloy'

#@ persist name="onx_named"
source: named__mat is named__mat__base

#@ persist name="z_daily"
source: z_daily__mat is z_daily__mat__base
