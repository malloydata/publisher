-- hammer/10-a-lookback-re-reads-a-window/ivk/ivk.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source events
-- sourceID: events@<hammer>/ivk/ivk.malloy
-- connection: orders_pg
-- sourceEntityId: 971043329a9131e6578c410fb125de259201504002885200fa7e294bac74b2dd
-- compiler key: 971043329a9131e6578c410fb125de259201504002885200fa7e294bac74b2dd (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."id" as "id",
     base."amount" as "amount",
     base."loaded_at" as "loaded_at"
  FROM public.ivk_events as base
)
SELECT 
   base."id" as "id",
   base."amount" as "amount",
   base."loaded_at" as "loaded_at"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/ivk/ivk.malloy
##! experimental.persistence

source: ev is orders_pg.table('public.ivk_events')

                                                                                                   
source: events is ev -> { select: id, amount, loaded_at }

-- ==== <hammer>/ivk/ivk.malloy.materialize.malloy
##! experimental.persistence
import { events__mat__base is events } from 'ivk.malloy'

#@ persist name="ivk_rows" refresh="incremental" watermark="loaded_at" merge_key=["id"] lookback="3h"
source: events__mat is events__mat__base -> {
  select:
    id,
    amount,
    loaded_at
}
