// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Fixture package for an inherited `#(access_filter)` on the entry point's
 * extend chain under a lock of the entry point's own, an inherited lock, or
 * none, with the field the filter reads defined again.
 *
 * Held as text rather than committed `.malloy` files on purpose: the model
 * frees `org_id` and declares it again, the very shape under test, which the
 * committed-file sweep in `src/service/compile/compile_restriction.spec.ts` refuses
 * for any `.malloy` file in the tree. Specs write it to a temp package
 * ({@link writeOwnLockInheritedFilterPackage}).
 */
import { writeTempPackage } from "../../../src/test_helpers/temp_package";

export const PACKAGE_NAME = "own-lock-inherited-filter";

export const MANIFEST = {
   name: "own-lock-inherited-filter",
   description:
      "Fixture: an inherited row filter on the entry point's extend chain, under a lock of the entry point's own, an inherited lock, or none, with the field the filter reads defined again. Every query either denies or answers bound to the column the filter was written against.",
};

export const BASE_MALLOY = `##! experimental.givens

// The gated base, in a file of its own, so \`model.malloy\` reaches its row
// filter through an import as well as through a same-file declaration.

#(secure)
given: GROUPS :: number[]

// \`org_id\` and \`owner\` differ on every row, so a filter misbound from one to
// the other returns a DIFFERENT row set, never merely an empty one. Bound
// correctly, GROUPS [1] admits ids 1 and 2; misbound to \`owner\`, ids 2 and 3.
#(access_filter) org_id in $GROUPS
source: imported_gated is duckdb.sql("""
   select * from (values
      (1, 1, 2, 'a'),
      (2, 1, 1, 'b'),
      (3, 2, 1, 'c'),
      (4, 2, 2, 'd')
   ) as t(id, org_id, owner, val)
""") extend {
   measure: n is count()
}
`;

export const MODEL_MALLOY = `##! experimental { givens composite_sources }

// Every source here reaches the row filter \`org_id in $GROUPS\` on its extend
// chain, and most of them then define \`org_id\` again (\`except:\` the column,
// then \`rename:\` \`owner\` onto its name), so the inherited filter, read by
// name on the entry point, would compare the wrong column. Each one must
// either deny or answer with the filter bound to the column it was written
// against: never the \`owner\` rows. Correct for GROUPS [1] is ids 1 and 2.

import "base.malloy"

given: ROLE :: string
given: VALS :: string[]

#(access_filter) org_id in $GROUPS
source: gated_parent is duckdb.sql("""
   select * from (values
      (1, 1, 2, 'a'),
      (2, 1, 1, 'b'),
      (3, 2, 1, 'c'),
      (4, 2, 2, 'd')
   ) as t(id, org_id, owner, val)
""") extend {
   measure: n is count()
}

// The rebinding derivation, with no lock: denied today (the control).
source: gate_redef is gated_parent extend { except: org_id } extend { rename: org_id is owner }

// Inherited row filter, own lock reading a given.
#(authorize) 'analyst' = $ROLE
source: locked_gate_redef is gate_redef extend { measure: m is count() }

// Inherited row filter, own lock that reads no given.
#(authorize) true
source: open_lock_gate_redef is gate_redef extend {}

// Inherited row filter, inherited lock declared NEARER than the filter.
#(authorize) 'analyst' = $ROLE
source: mid_lock is gate_redef extend {}
source: inherits_both is mid_lock extend { dimension: tag is 'x' }

// The same lock declared above the rebinding instead of below it.
#(authorize) 'analyst' = $ROLE
source: lock_above is gated_parent extend {}
source: lock_above_redef is lock_above extend { except: org_id } extend { rename: org_id is owner }

// A longer chain: the rebinding split across sources, the lock in between.
source: chain_1 is gated_parent extend { except: org_id }
source: chain_2 is chain_1 extend { rename: org_id is owner }
#(authorize) 'analyst' = $ROLE
source: chain_3 is chain_2 extend {}
source: chain_4 is chain_3 extend { dimension: tag is 'y' }

// Own lock AND own row filter: the own filter replaces the inherited one on
// its route (docs/authorize.md), and binds to this source's own fields.
#(authorize) 'analyst' = $ROLE
#(access_filter) org_id in $GROUPS
source: own_both is gate_redef extend {}

// Own row filter only, over the rebinding: replaces the inherited one too.
#(access_filter) val in $VALS
source: own_filter_redef is gate_redef extend {}

// Own row filter over a source with an inherited lock and an inherited row filter.
#(access_filter) val in $VALS
source: own_filter_inh_lock is mid_lock extend {}

// Controls: the same shapes WITHOUT the rebinding serve, correctly bound.
#(authorize) 'analyst' = $ROLE
source: locked_plain is gated_parent extend { measure: m is count() }
#(authorize) 'analyst' = $ROLE
source: locked_renamed_other is gated_parent extend { rename: label is val }

// A plain model-file rename of the locked entry point.
source: alias_locked is locked_gate_redef

// Through an import: the filter is declared in base.malloy.
#(authorize) 'analyst' = $ROLE
source: locked_imported_redef is imported_gated extend { except: org_id } extend { rename: org_id is owner }

// A query-source derivation of the locked, rebinding source.
#(authorize) 'analyst' = $ROLE
source: derived_locked is locked_gate_redef -> { group_by: id, org_id, val }

// A composite with its own lock over the rebinding member.
#(authorize) 'analyst' = $ROLE
source: comp_locked is compose(gate_redef, gated_parent)

// Named views and queries over the locked, rebinding source.
#(authorize) 'analyst' = $ROLE
source: locked_with_view is gate_redef extend {
   view: by_id is { group_by: id, org_id, val }
}
query: q_locked is locked_gate_redef -> { group_by: id, org_id, val }
`;

export const FILES: Record<string, string> = {
   "base.malloy": BASE_MALLOY,
   "model.malloy": MODEL_MALLOY,
};

/** Write the fixture package to a fresh temp directory. */
export function writeOwnLockInheritedFilterPackage(): {
   dir: string;
   cleanup: () => void;
} {
   return writeTempPackage(FILES, {
      name: PACKAGE_NAME,
      manifest: MANIFEST,
      prefix: "own-lock-inherited-filter-",
   });
}
