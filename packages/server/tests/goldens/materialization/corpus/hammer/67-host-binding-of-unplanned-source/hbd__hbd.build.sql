-- hammer/67-host-binding-of-unplanned-source/hbd/hbd.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source all_rows
-- sourceID: all_rows@<hammer>/hbd/hbd.malloy
-- connection: orders_pg
-- sourceEntityId: e4602c5b0af31c1f245edd939382d839251e6668e80a37b4896b696d05eb0451
-- compiler key: e4602c5b0af31c1f245edd939382d839251e6668e80a37b4896b696d05eb0451 (the sourceEntityId)
-- build SQL:
SELECT 
   base."order_id" as "order_id",
   base."region" as "region",
   base."amount" as "amount"
FROM public.hbd_orders as base

-- generated files

-- ==== <hammer>/hbd/hbd.malloy
##! experimental.persistence
##! experimental.persistence
##! experimental.givens

given: REGION :: filter<string> is f'US'

source: base is orders_pg.table('public.hbd_orders')

// Eligible and query-shaped, so it is a build root and really materializes. Its
// columns match `scoped` below, which is what makes the forged binding compile
// rather than self-correct through the fallback ladder.
                                      
source: all_rows is base -> {
  select: order_id, region, amount
}

// UNPLANNED. No `#@ persist`, so the plan has no entry for it at all — not a
// refusal, an absence. Row-level filtered by a given, which is what makes the
// absence matter.
source: scoped is base extend {
  where: region ~ $REGION
}

#@ persist name="hbd_all" storage=lake
source: all_rows__persist is all_rows
