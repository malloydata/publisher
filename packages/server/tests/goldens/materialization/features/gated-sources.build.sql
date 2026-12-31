-- feature: gated sources: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source gated_mat
-- sourceID: gated_mat@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: 2fb8664ad258cbf11ce27625e74ea633cc6185ef836e29fbc9f91dfdfc7c6f01
-- compiler key: b20eef795ad813e7a8ff05577d6170215a1c0098037e75e069fec66b94fd9e9a
-- build SQL:
SELECT 
   base."id" as "id",
   base."customer_id" as "customer_id",
   base."region" as "region",
   base."status" as "status",
   base."amount" as "amount",
   base."discount" as "discount",
   base."order_date" as "order_date",
   base."created_at" as "created_at",
   base."order" as "order"
FROM 'data/orders_raw.parquet' as base

-- ==== source locked_mat
-- sourceID: locked_mat@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: c208c901ffe4c7d85f07c98a89b042915b63122ca89acd626f71401eec626bf7
-- compiler key: b20eef795ad813e7a8ff05577d6170215a1c0098037e75e069fec66b94fd9e9a
-- build SQL:
SELECT 
   base."id" as "id",
   base."customer_id" as "customer_id",
   base."region" as "region",
   base."status" as "status",
   base."amount" as "amount",
   base."discount" as "discount",
   base."order_date" as "order_date",
   base."created_at" as "created_at",
   base."order" as "order"
FROM 'data/orders_raw.parquet' as base

-- ==== source by_column__rollup__region_status__5f704d70
-- sourceID: by_column__rollup__region_status__5f704d70@<pkg>/m.malloy.preaggregate.malloy
-- connection: duckdb
-- sourceEntityId: 84b2b2f8d97db472374cbbd2100d85fcef9d7eff8f24a759e9a075d515d5ce9e
-- compiler key: 45a0deddb9e26a859f2480ba6c01daba6d2a6dcbc3fa2512ceb3189ea1552c03
-- build SQL:
SELECT 
   base."region" as "region",
   base."status" as "status",
   COALESCE(SUM(base."amount"),0) as "total__partial"
FROM 'data/orders_raw.parquet' as base
GROUP BY 1,2
ORDER BY 3 desc NULLS LAST

-- ==== source by_lock__rollup__status__eb4380b4
-- sourceID: by_lock__rollup__status__eb4380b4@<pkg>/m.malloy.preaggregate.malloy
-- connection: duckdb
-- sourceEntityId: f455b01f987bc92a1e8a785c1e771990359ffcd5af0072d5a1abf32b35c8b710
-- compiler key: 733e68547d37f986b2aefbca1b49c1f3b7c2ae7b10c94f79dba214b6c735295d
-- build SQL:
SELECT 
   base."status" as "status",
   COALESCE(SUM(base."amount"),0) as "total__partial"
FROM 'data/orders_raw.parquet' as base
GROUP BY 1
ORDER BY 2 desc NULLS LAST

-- generated files

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { gated_mat__mat__base is gated_mat } from 'm.malloy'
import { locked_mat__mat__base is locked_mat } from 'm.malloy'

#@ persist name="gated_mat"
source: gated_mat__mat is gated_mat__mat__base -> {
  select:
    id,
    customer_id,
    region,
    status,
    amount,
    discount,
    order_date,
    created_at,
    order
}

#@ persist name="locked_mat"
source: locked_mat__mat is locked_mat__mat__base -> {
  select:
    id,
    customer_id,
    region,
    status,
    amount,
    discount,
    order_date,
    created_at,
    order
}

-- ==== <pkg>/m.malloy.preaggregate.malloy
##! experimental.persistence
import { by_column__rollup_base is by_column } from "m.malloy"
import { by_lock__rollup_base is by_lock } from "m.malloy"

#@ persist
source: by_column__rollup__region_status__5f704d70 is by_column__rollup_base -> {
  group_by:
    region
    status
  aggregate:
    total__partial is amount.sum()
}

#@ persist
source: by_lock__rollup__status__eb4380b4 is by_lock__rollup_base -> {
  group_by:
    status
  aggregate:
    total__partial is amount.sum()
}
