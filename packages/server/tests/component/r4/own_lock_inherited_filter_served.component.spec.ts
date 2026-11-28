// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The served copy keeps the inherited row filter's bind proof under a lock of
 * the entry point's own. A stored source sits under a gated chain whose
 * extend defines the filtered name again (`except:` then `rename:` another
 * column onto it), with a lock on the entry point; and a stored source is
 * itself declared under such a lock. Live and served alike, each query either
 * denies or answers with the filter bound to the column it was written
 * against, never the other column's rows.
 *
 * `org_id` and `owner` differ on every row: bound, GROUPS [1] is ids 1 and 2;
 * misbound, ids 2 and 3.
 *
 * `sel.malloy` imports the rebinding derivation WITHOUT the gated source it
 * derives from: the filter's writer must come from `m.malloy`'s own compile,
 * not from the derivation that shares its note.
 *
 * Through a real package (plan, build, bind, the served copy, the router), on
 * DuckDB.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";

const ORGS = "id,org_id,owner,val\n1,1,2,a\n2,1,1,b\n3,2,1,c\n4,2,2,d\n";

const MODEL = `##! experimental { persistence givens }

#(secure)
given: GROUPS :: number[]
given: ROLE :: string

#(materialize) name="orgs_stored"
source: orgs_stored is duckdb.table('orgs.csv') extend { where: id > 0 }

#(access_filter) org_id in $GROUPS
source: gated is orgs_stored extend {}

source: gate_redef is gated extend { except: org_id } extend { rename: org_id is owner }

#(authorize) 'analyst' = $ROLE
source: locked_gate_redef is gate_redef extend {}

#(authorize) 'analyst' = $ROLE
source: mid_lock is gate_redef extend {}
source: inherits_both is mid_lock extend {}

#(authorize) 'analyst' = $ROLE
source: locked_plain is gated extend {}

source: gated_plain is gated extend {}

// A stored source declared under the lock, over the rebinding.
#(authorize) 'analyst' = $ROLE
#(materialize) name="locked_stored"
source: locked_stored is gate_redef extend { where: id > -1 }
`;

// Imports the rebinding derivation without the gated source it derives from.
const SELECTIVE = `##! experimental { persistence givens }
import { GROUPS, ROLE, orgs_stored, gate_redef, gated_plain } from "m.malloy"

#(authorize) 'analyst' = $ROLE
source: sel_locked is gate_redef extend {}
`;

const ANALYST = { GROUPS: [1], ROLE: "analyst" };
const SELECTIVE_DENIED = ["gate_redef", "sel_locked"] as const;
const DENIED = [
   "gate_redef",
   "locked_gate_redef",
   "inherits_both",
   "locked_stored",
] as const;
const rows = (s: string) => `run: ${s} -> { group_by: id; order_by: id }`;

function outcome(o: Outcome | undefined): {
   denied: boolean;
   ids?: number[];
   error?: string;
} {
   if (!o) return { denied: false, error: "missing" };
   if ("error" in o) return { denied: true, error: o.error };
   return {
      denied: false,
      ids: (o.answer.rows as { id: number | bigint }[]).map((r) =>
         Number(r.id),
      ),
   };
}

describe("an inherited row filter under an own lock, live and served", () => {
   const live: Record<string, Outcome> = {};
   const served: Record<string, Outcome> = {};
   let fixture: LoadedFixture | undefined;
   let loader: Awaited<ReturnType<typeof loadFixture>> | undefined;
   let restore: () => void;

   beforeAll(async () => {
      restore = installSettings({
         env: {
            PERSIST_STORAGE_MODE: "on",
            PUBLISHER_MATERIALIZE: "true",
            PUBLISHER_MATERIALIZE_GATED_SOURCES: "true",
         },
      }).restore;
      await freshLoadPool();
      loader = await loadFixture({
         "m.malloy": MODEL,
         "sel.malloy": SELECTIVE,
         "orgs.csv": ORGS,
      });
      const runs: [string, string][] = [
         ...[...DENIED, "locked_plain"].map(
            (s) => ["m.malloy", s] as [string, string],
         ),
         ...[...SELECTIVE_DENIED, "gated_plain"].map(
            (s) => ["sel.malloy", s] as [string, string],
         ),
      ];
      for (const [file, s] of runs) {
         live[`${file} ${s}`] = await loader.run(file, rows(s), ANALYST);
      }
      fixture = await loader.bind();
      for (const [file, s] of runs) {
         served[`${file} ${s}`] = await fixture.run(file, rows(s), ANALYST);
      }
   }, 600_000);

   afterAll(async () => {
      await fixture?.dispose();
      await loader?.dispose().catch(() => {});
      restore?.();
      await freshLoadPool();
   });

   it("builds the stored base", () => {
      expect(fixture?.built.map((b) => b.name)).toContain("orgs_stored");
   });

   const denied = [
      ...DENIED.map((s) => `m.malloy ${s}`),
      // Imported without the source that wrote the filter.
      ...SELECTIVE_DENIED.map((s) => `sel.malloy ${s}`),
   ];
   for (const key of denied) {
      it(`${key}: denies live and served, never the other column's rows`, () => {
         for (const o of [live[key], served[key]]) {
            const got = outcome(o);
            expect(got.ids).toBeUndefined();
            expect(got.denied).toBe(true);
            expect(got.error).toContain("Access denied");
         }
      });
   }

   it("locked_plain, and gated_plain imported alone: answer the filter's rows live and served", () => {
      for (const key of ["m.malloy locked_plain", "sel.malloy gated_plain"]) {
         expect(outcome(live[key]).ids).toEqual([1, 2]);
         expect(outcome(served[key]).ids).toEqual([1, 2]);
      }
   });
});
