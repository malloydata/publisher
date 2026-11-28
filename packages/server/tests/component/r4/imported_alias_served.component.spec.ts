// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A row filter reached through an ALIASED selective import, live and served.
 * The served copy compiles a rewritten text of the imported file, so it finds
 * the filter's writer by the local holder's namesake in that file's own
 * compile. The namesake is the name the holder was declared under, never the
 * importer's alias: `import { gated is gate_redef }` names the rebinding
 * derivation after the source that wrote the filter, and matching on the
 * alias took the derivation for the writer.
 *
 * Both layouts of the stored base are checked: on one line, and spread over
 * several, which moves every later note in the copy's rewrite.
 *
 * `org_id` and `owner` differ on every row: bound, GROUPS [1] is ids 1 and 2;
 * misbound, ids 2 and 3.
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

const BASE_LAYOUTS = {
   "one line": "extend { where: id > 0 }",
   "several lines": "extend {\n   where:\n      id\n      >\n      0\n}",
};

const model = (base: string) => `##! experimental { persistence givens }

#(secure)
given: GROUPS :: number[]
given: ROLE :: string

#(materialize) name="orgs_stored"
source: orgs_stored is duckdb.table('orgs.csv') ${base}

#(access_filter) org_id in $GROUPS
source: gated is orgs_stored extend {}

source: gate_redef is gated extend { except: org_id } extend { rename: org_id is owner }
`;

const FILES = {
   // The rebinding derivation, under the name of the filter's writer.
   "alias.malloy": `##! experimental { persistence givens }
import { GROUPS, ROLE, orgs_stored, gated is gate_redef } from "m.malloy"

#(authorize) 'analyst' = $ROLE
source: alias_locked is gated extend {}
`,
   // Under a name nothing else has.
   "alias_zz.malloy": `##! experimental { persistence givens }
import { GROUPS, ROLE, orgs_stored, zz is gate_redef } from "m.malloy"
`,
   // The writer renamed, the derivation under its own name.
   "alias_base.malloy": `##! experimental { persistence givens }
import { GROUPS, ROLE, orgs_stored, base is gated, gate_redef } from "m.malloy"
`,
   // The writer renamed to the derivation's name, and the derivation to the writer's.
   "swapped.malloy": `##! experimental { persistence givens }
import { GROUPS, ROLE, orgs_stored, gate_redef is gated, gated is gate_redef } from "m.malloy"
`,
   "sel.malloy": `##! experimental { persistence givens }
import { GROUPS, ROLE, orgs_stored, gate_redef } from "m.malloy"
`,
};

const DENIED: [string, string][] = [
   ["alias.malloy", "gated"],
   ["alias.malloy", "alias_locked"],
   ["alias_zz.malloy", "zz"],
   ["alias_base.malloy", "gate_redef"],
   ["swapped.malloy", "gated"],
   ["sel.malloy", "gate_redef"],
   ["m.malloy", "gate_redef"],
];
const BOUND: [string, string][] = [
   ["m.malloy", "gated"],
   ["alias_base.malloy", "base"],
   ["swapped.malloy", "gate_redef"],
];

const ANALYST = { GROUPS: [1], ROLE: "analyst" };
const rows = (s: string) => `run: ${s} -> { group_by: id; order_by: id }`;

function outcome(o: Outcome | undefined): { denied: boolean; ids?: number[] } {
   if (!o || "error" in o) return { denied: !!o };
   return {
      denied: false,
      ids: (o.answer.rows as { id: number | bigint }[]).map((r) =>
         Number(r.id),
      ),
   };
}

for (const [layout, base] of Object.entries(BASE_LAYOUTS)) {
   describe(`an aliased selective import of a row-filtered chain, live and served (stored base on ${layout})`, () => {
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
            "m.malloy": model(base),
            ...FILES,
            "orgs.csv": ORGS,
         });
         for (const [file, s] of [...DENIED, ...BOUND]) {
            live[`${file} ${s}`] = await loader.run(file, rows(s), ANALYST);
         }
         fixture = await loader.bind();
         for (const [file, s] of [...DENIED, ...BOUND]) {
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

      for (const [file, s] of DENIED) {
         it(`${file} ${s}: denies live and served, never the other column's rows`, () => {
            for (const o of [live[`${file} ${s}`], served[`${file} ${s}`]]) {
               expect(outcome(o)).toEqual({ denied: true });
            }
         });
      }

      for (const [file, s] of BOUND) {
         it(`${file} ${s}: answers the filter's rows live and served`, () => {
            for (const o of [live[`${file} ${s}`], served[`${file} ${s}`]]) {
               expect(outcome(o).ids).toEqual([1, 2]);
            }
         });
      }
   });
}
