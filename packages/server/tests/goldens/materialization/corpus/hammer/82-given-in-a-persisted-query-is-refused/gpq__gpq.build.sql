-- hammer/82-given-in-a-persisted-query-is-refused/gpq/gpq.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source inside
-- sourceID: inside@<hammer>/gpq/gpq.malloy
-- connection: orders_pg
-- sourceEntityId: 78e9ee9ab6f3282fb8617778e041ddaffbdbdec6ec0e6bd7473ccf8ff350a8e0
-- compiler key: 41ff73b07efa80677be3770a265405264bd23e22a0fa100d9b4027ff6b41fd5a
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."org_id" as "org_id"
  FROM (SELECT org_id, amount FROM public.gpq_rows) as base
  WHERE base."org_id"=1
)
SELECT 
   base."amount" as "amount",
   base."org_id" as "org_id"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/gpq/gpq.malloy.materialize.malloy
##! experimental.persistence
import { inside__mat__base is inside } from 'gpq.malloy'

#@ persist name="gpq_inside"
source: inside__mat is inside__mat__base -> {
  select:
    amount,
    org_id
}
