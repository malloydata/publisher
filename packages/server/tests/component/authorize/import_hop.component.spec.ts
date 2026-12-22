// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `#(authorize)` when the gated source arrives through an `import`.
 *
 * The gate is enforced by grafting its condition onto the gated source inside
 * a clone of the model, recompiling, then proving the condition landed. That
 * works only when the recompile RE-DERIVES the run target from
 * `contents[graftTarget]`. It fails whenever the recompile reuses a pre-graft
 * snapshot of the struct — and an `import` is exactly what produces one:
 * `import-statement.js` marks every imported entry `exported: false`, and
 * `named-source.js` INLINES an unexported entry's struct at the reference
 * site instead of emitting a name. The graft then lands on a `contents` entry
 * nothing consults, the proof correctly reports the condition missing, and an
 * AUTHORIZED caller is denied — byte-identical to a real denial.
 *
 * No fixture anywhere else puts a gated source behind an `import`, which is
 * why this shipped broken. Every test here uses two files for that reason;
 * collapsing one into a single file makes it pass while testing nothing.
 */
import { unrecordedAudit } from "../../../src/service/governance/access_record";
import { describe, expect, it } from "bun:test";
import { loadAuthorizeModel } from "../../../src/test_helpers/authorize_fixture";

const ROW_FIELD_GATE = `##! experimental.givens

#(secure)
given:
  GROUPS :: number[]

#(access_filter) org_id in $GROUPS
source: gated is duckdb.table('orgtable') extend {
  measure: c is count()
}
`;

/** `compactResult` rows from `runQuery`, as this file's count shape. */
function countRows(result: unknown): { c: number }[] {
   return (result as { compactResult?: unknown }).compactResult as {
      c: number;
   }[];
}

describe("a query_source built on an imported gated source", () => {
   it("aggregates over the CALLER's rows, not every tenant's", async () => {
      // A gated `query_source` aggregates over the rows the caller may see.
      //
      // Worth stating because an earlier version of this change claimed the
      // opposite: this is NOT a behaviour change to any previously-working
      // shape. `graftIntoNamedQuerySnapshots` only touches a stored query
      // whose `structRef` is an INLINED struct, which happens exactly when the
      // source arrived unexported through an `import`. A locally-declared
      // source is exported, so its named query stores the NAME `per_org` and
      // the sweep skips it -- measured identical with and without the sweep.
      // The imported shape below did not previously produce a different
      // number either; it produced a 403.
      const { model, cleanup } = await loadAuthorizeModel(
         {
            "gate.malloy": ROW_FIELD_GATE,
            "dash.malloy": `##! experimental.givens
import "gate.malloy"

source: per_org is gated -> { group_by: org_id; aggregate: n is count() }

query: tile is per_org -> { aggregate: c is count() }
`,
         },
         "dash.malloy",
      );
      try {
         // Seed data holds two orgs. A caller scoped to one sees ONE group.
         const one = await model.runQuery(unrecordedAudit(), {
            queryName: "tile",
            givens: { GROUPS: [1] },
         });
         expect(countRows(one)).toEqual([{ c: 1 }]);

         // Scoped to both, the same tile counts two -- so the number tracks
         // the caller rather than being uniformly filtered or uniformly not.
         const both = await model.runQuery(unrecordedAudit(), {
            queryName: "tile",
            givens: { GROUPS: [1, 2] },
         });
         expect(countRows(both)).toEqual([{ c: 2 }]);
      } finally {
         await cleanup();
      }
   });
});

describe("a model-level named query over an imported gated source", () => {
   // The documented single-query dashboard shape (`docs/dashboards.md`):
   // `import` + `# artifact` on a model-level `query:`. Pre-existing, not a
   // regression — the stored `NamedQueryDef` holds its own pre-graft
   // `structRef` snapshot, which `query-reference.js` reuses verbatim.
   it("filters to the caller's rows rather than denying", async () => {
      const { model, cleanup } = await loadAuthorizeModel(
         {
            "gate.malloy": ROW_FIELD_GATE,
            "dash.malloy": `##! experimental.givens
import "gate.malloy"

query: tile is gated -> { aggregate: c }
`,
         },
         "dash.malloy",
      );
      try {
         const result = await model.runQuery(unrecordedAudit(), {
            queryName: "tile",
            givens: { GROUPS: [2] },
         });
         expect(countRows(result)).toEqual([{ c: 2 }]);
      } finally {
         await cleanup();
      }
   });

   it("leaves an UNGATED imported source's named query untouched", async () => {
      // Precision control: passes before and after the fix. Proves the graft
      // reaches the gated query only, rather than spraying every named query
      // that happens to read an imported source.
      const { model, cleanup } = await loadAuthorizeModel(
         {
            "gate.malloy": ROW_FIELD_GATE,
            "plain.malloy": `source: plain is duckdb.table('orgtable') extend {
  measure: c is count()
}
`,
            "dash.malloy": `##! experimental.givens
import "gate.malloy"
import "plain.malloy"

query: gated_tile is gated -> { aggregate: c }
query: plain_tile is plain -> { aggregate: c }
`,
         },
         "dash.malloy",
      );
      try {
         const result = await model.runQuery(unrecordedAudit(), {
            queryName: "plain_tile",
            givens: { GROUPS: [1] },
         });
         // All 4 rows: the gate on the sibling source must not reach here.
         expect(countRows(result)).toEqual([{ c: 4 }]);
      } finally {
         await cleanup();
      }
   });
});
