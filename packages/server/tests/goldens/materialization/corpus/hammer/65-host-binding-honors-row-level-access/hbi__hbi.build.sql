-- hammer/65-host-binding-honors-row-level-access/hbi/hbi.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source all_rollup
-- sourceID: all_rollup@<hammer>/hbi/hbi.malloy
-- connection: orders_pg
-- sourceEntityId: 50e08c877886851d137cfa81f0c95d5dd2735057201536a5d54273b0847ec264
-- compiler key: 50e08c877886851d137cfa81f0c95d5dd2735057201536a5d54273b0847ec264 (the sourceEntityId)
-- build SQL:
SELECT 
   base."region" as "region",
   COALESCE(SUM(base."amount"),0) as "t"
FROM public.hbi_orders as base
GROUP BY 1
ORDER BY 2 desc NULLS LAST

-- ==== source scoped_rollup
-- sourceID: scoped_rollup@<hammer>/hbi/hbi.malloy
-- connection: orders_pg
-- sourceEntityId: b1c4ae28e6520a507f4ffbfabb12725bfa8c3550e843b3026ec8853301598994
-- compiler key: b1c4ae28e6520a507f4ffbfabb12725bfa8c3550e843b3026ec8853301598994 (the sourceEntityId)
-- build SQL:
SELECT 
   base."region" as "region",
   COALESCE(SUM(base."amount"),0) as "t"
FROM public.hbi_orders as base
WHERE base."region" = 'US'
GROUP BY 1
ORDER BY 2 desc NULLS LAST

-- generated files

-- ==== <hammer>/hbi/hbi.malloy
##! experimental.persistence
##! experimental.persistence
##! experimental.givens

given: REGION :: filter<string> is f'US'

source: base is orders_pg.table('public.hbi_orders')

// Eligible: no given anywhere in its lineage. This one really materializes.
                                      
source: all_rollup is base -> {
  group_by: region
  aggregate: t is amount.sum()
}

// INELIGIBLE: the persisted query READS `scoped`'s given-filtered `where:`, so the
// build would bake `$REGION`'s value into the artifact. Annotated, and query-shaped,
// so it is a build root Malloy hands to the plan — but the storage-tier eligibility
// gate refuses it there (`givens-refused` pins the same refusal on the build path),
// so it lands in `refusedSources` and never reaches `sources`. No honest manifest
// can carry this source.
source: scoped is base extend {
  where: region ~ $REGION
}

                                         
source: scoped_rollup is scoped -> {
  group_by: region
  aggregate: t is amount.sum()
}

#@ persist name="hbi_all" storage=lake
source: all_rollup__persist is all_rollup

#@ persist name="hbi_scoped" storage=lake
source: scoped_rollup__persist is scoped_rollup
