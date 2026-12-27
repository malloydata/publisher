-- hammer/09-a-late-row-below-the-last-run-is-written/ivl/ivl.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source events
-- sourceID: events@<hammer>/ivl/ivl.malloy
-- connection: orders_pg
-- sourceEntityId: 9f36ffeb0e50c304b993fd6c693a33589099f3651b86d41b93001732219cc041
-- compiler key: abf968daebe4240a717625a853a7ff71aab012e330a5205698597a0ada3ee3e8
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."id" as "id",
     base."amount" as "amount",
     base."loaded_at" as "loaded_at"
  FROM public.ivl_events as base
)
SELECT 
   base."id" as "id",
   base."amount" as "amount",
   base."loaded_at" as "loaded_at"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/ivl/ivl.malloy.materialize.malloy
##! experimental.persistence
import { events__mat__base is events } from 'ivl.malloy'

#@ persist name="ivl_rows" refresh="incremental" watermark="loaded_at" merge_key=["id"]
source: events__mat is events__mat__base -> {
  select:
    id,
    amount,
    loaded_at
}
