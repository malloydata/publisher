-- hammer/115-a-mixed-case-or-reserved-persist-name-needs-no-quoting/pn/pn.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source mixed
-- sourceID: mixed@<hammer>/pn/pn.malloy
-- connection: orders_pg
-- sourceEntityId: a51ea7715acc059bbbc4cb6e96ac5b06046f3fa5b706b94d2730641fe175680a
-- compiler key: a51ea7715acc059bbbc4cb6e96ac5b06046f3fa5b706b94d2730641fe175680a (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM public.pn_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total" as "total"
FROM __stage0 as base

-- ==== source reserved
-- sourceID: reserved@<hammer>/pn/pn.malloy
-- connection: orders_pg
-- sourceEntityId: fa038734dd366af9ed31c6a3c5ba118ae2b4064c8faa6e483a47d68454bfd827
-- compiler key: fa038734dd366af9ed31c6a3c5ba118ae2b4064c8faa6e483a47d68454bfd827 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total",
     COUNT(1) as "n"
  FROM public.pn_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total" as "total",
   base."n" as "n"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/pn/pn.malloy.materialize.malloy
##! experimental.persistence
import { mixed__mat__base is mixed } from 'pn.malloy'
import { reserved__mat__base is reserved } from 'pn.malloy'

#@ persist name="OrdersDaily"
source: mixed__mat is mixed__mat__base -> {
  select:
    order_date,
    total
}

#@ persist name="order"
source: reserved__mat is reserved__mat__base -> {
  select:
    order_date,
    total,
    n
}
