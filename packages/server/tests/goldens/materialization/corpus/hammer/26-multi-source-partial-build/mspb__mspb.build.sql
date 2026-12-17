-- hammer/26-multi-source-partial-build/mspb/mspb.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source by_date
-- sourceID: by_date@<hammer>/mspb/mspb.malloy
-- connection: orders_pg
-- sourceEntityId: 07ebf3a9abb46395ca8a2e271fbb60730ecea03beb9c8ca3288351f7d1494bd9
-- compiler key: 07ebf3a9abb46395ca8a2e271fbb60730ecea03beb9c8ca3288351f7d1494bd9 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.mspb_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source by_region
-- sourceID: by_region@<hammer>/mspb/mspb.malloy
-- connection: orders_pg
-- sourceEntityId: 701e5f6d65b01eda3e55c87a5027df91f2dafa0fc103e0b07754fde992ef2231
-- compiler key: 701e5f6d65b01eda3e55c87a5027df91f2dafa0fc103e0b07754fde992ef2231 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."region" as "region",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.mspb_orders as base
  GROUP BY 1
  ORDER BY 2 desc NULLS LAST
)
SELECT 
   base."region" as "region",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/mspb/mspb.malloy.materialize.malloy
##! experimental.persistence
import { by_date__mat__base is by_date } from 'mspb.malloy'
import { by_region__mat__base is by_region } from 'mspb.malloy'

#@ persist name="mspb_by_date"
source: by_date__mat is by_date__mat__base -> {
  select:
    order_date,
    total_amount
}

#@ persist name="mspb_by_region"
source: by_region__mat is by_region__mat__base -> {
  select:
    region,
    total_amount
}
