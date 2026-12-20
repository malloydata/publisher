-- hammer/129-an-own-name-over-an-inherited-persist-keeps-its-own-table/onx/onx.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source named
-- sourceID: named@<hammer>/onx/onx.malloy
-- connection: orders_pg
-- sourceEntityId: c67be44bb899edd36f8621c6ad6e137ad0a5e6f8eb11b39462173c75068fcbad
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
-- sourceEntityId: 919e5d4cea76ce16cbf9062ca69821e3c6e6a0ac02099a6e3a2ff4cafeef2bc1
-- compiler key: 79429f9e70eec112a3557fb48c642abb9f72202b0b25e95210ac406f00b2a5bc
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
