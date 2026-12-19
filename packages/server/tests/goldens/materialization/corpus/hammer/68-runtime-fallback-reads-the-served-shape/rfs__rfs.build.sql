-- hammer/68-runtime-fallback-reads-the-served-shape/rfs/rfs.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source daily
-- sourceID: daily@<hammer>/rfs/rfs.malloy
-- connection: orders_pg
-- sourceEntityId: 63eb6f138def5a8cec8822721ecfcaf8283ab8c37d6c3f908ae852f806e0b582
-- compiler key: 63eb6f138def5a8cec8822721ecfcaf8283ab8c37d6c3f908ae852f806e0b582 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total"
  FROM public.rfs_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total" as "total"
FROM __stage0 as base

-- ==== source weekly
-- sourceID: weekly@<hammer>/rfs/rfs.malloy
-- connection: orders_pg
-- sourceEntityId: e0ed5e3dbe1b187a1a8c4eff065bfd44dcab5c94161cae2973de802ef7571f21
-- compiler key: e0ed5e3dbe1b187a1a8c4eff065bfd44dcab5c94161cae2973de802ef7571f21 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COUNT(1) as "orders_count"
  FROM public.rfs_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."orders_count" as "orders_count"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/rfs/rfs.malloy.materialize.malloy
##! experimental.persistence
import { daily__mat__base is daily } from 'rfs.malloy'
import { weekly__mat__base is weekly } from 'rfs.malloy'

#@ persist name="rfs_daily" freshness.fallback="live"
source: daily__mat is daily__mat__base -> {
  select:
    order_date,
    total
}

#@ persist name="rfs_weekly" freshness.fallback="refuse"
source: weekly__mat is weekly__mat__base -> {
  select:
    order_date,
    orders_count
}
