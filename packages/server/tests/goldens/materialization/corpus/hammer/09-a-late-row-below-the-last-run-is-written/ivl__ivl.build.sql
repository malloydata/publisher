-- hammer/09-a-late-row-below-the-last-run-is-written/ivl/ivl.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source events
-- sourceID: events@<hammer>/ivl/ivl.malloy
-- connection: orders_pg
-- sourceEntityId: 9f36ffeb0e50c304b993fd6c693a33589099f3651b86d41b93001732219cc041
-- compiler key: 5f853126c98e0bbbf7adcd993bc8d647ba38b72889f448af72cdc21a79ef89fb
-- build SQL:
SELECT 
   base."id" as "id",
   base."amount" as "amount",
   base."loaded_at" as "loaded_at"
FROM public.ivl_events as base

-- generated files

-- ==== <hammer>/ivl/ivl.malloy
##! experimental.persistence

source: ev is orders_pg.table('public.ivl_events')

                                                                                     
source: events is ev -> { select: id, amount, loaded_at }

-- ==== <hammer>/ivl/ivl.malloy.materialize.malloy
##! experimental.persistence
import { events__mat__base is events } from 'ivl.malloy'

#@ persist name="ivl_rows" refresh="incremental" watermark="loaded_at" merge_key=["id"]
source: events__mat is events__mat__base
