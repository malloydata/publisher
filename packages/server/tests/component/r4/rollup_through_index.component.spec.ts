// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(rollup)` read through a curated `index.malloy` that does not name its
 * base, through the real package path (plan, build, bind, router, verdict).
 *
 * Malloy imports are not transitive and record no edge for an extension of
 * a table-backed source, so an index that imports only the file declaring
 * `t3 is t2 extend { … }` holds no node for `t2`. The router looked for a
 * rollup only among the sources the queried model holds, so every query
 * through such an index was answered live (`considered: []`), while the
 * serve verdict, which read reach differently, said `serves`. The router now
 * walks the same chain across files the served copy and the verdict read
 * (`RefinementChains`), and plans a base it reaches that way in the model
 * that declares it.
 *
 * - an extension in another file, published alone by the index: answered
 *   from the rollup, equal to live;
 * - an extension in another file over a gated base (`#(access_filter)`
 *   reading a given, on a grain dimension): answered from the rollup for a
 *   caller with the given, with live's rows, and refused for a caller
 *   without it, as live refuses;
 * - the base published beside a source in another file that extends it and
 *   reads one of its internal columns: still answered live, as on main,
 *   until the variant compile retargets an importer the index reaches
 *   through another file (a follow-up);
 * - a gate on the extension alone, over an ungated base: a rollup not built
 *   for a gate never answers past one, so the query answers live, exactly
 *   as it does in the extension's own file;
 * - a source re-exported through an intermediate file (the index imports
 *   only `mid.malloy`, which imports the declaring file and exports the
 *   source): answered from the rollup, equal to live;
 * - a source that reads the base only as a query's input: never answered
 *   from the rollup, and the verdict says `unreachable`;
 * - in each, the verdict is `serves` exactly when a query answers from the
 *   rollup.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { GivenValue } from "@malloydata/malloy";
import { installSettings } from "../../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";
import { rowDifference } from "./harness";

const ORDERS =
   "id,amount,region\n1,10,east\n2,20,west\n3,30,east\n4,5,west\n5,7,north\n";

const OBSERVATIONS =
   "id,valid,region,sp,how_many,season\n" +
   "1,1,US-NY,a,3,2023\n2,1,US-NY,b,4,2023\n3,0,US-NY,a,100,2023\n" +
   "4,1,CA-ON,a,5,2023\n5,1,CA-ON,b,6,2024\n6,1,US-NY,a,7,2024\n";
const SPECIES = "code,name\na,Cardinal\nb,Jay\n";

/** The curated base: every column internal, a row filter, a rollup. */
const OBS_BASE = `##! experimental.access_modifiers
source: obs_base is duckdb.table('obs.csv') include { internal: * } extend {
  where: valid = 1
  primary_key: id
  dimension: state_province is region
  dimension: season_n is season
  measure:
    #(rollup) grain=["season_n", "state_province"]
    birds is how_many.sum()
}
`;
/** Another file's extension that reads an internal column of the base. */
const OBS = `##! experimental.access_modifiers
import "base.malloy"
source: obs is obs_base extend {
  join_one: species is duckdb.table('species.csv') on sp = species.code
}
`;
/** {@link OBS_BASE} with its own gate, on a grain dimension. */
const GATED_OBS_BASE = OBS_BASE.replace(
   "##! experimental.access_modifiers\n",
   "##! experimental { access_modifiers givens }\ngiven: STATES :: string[]\n#(access_filter) state_province in $STATES\n",
);
/** The gated domain, in a third file. */
const DOMAINS = `##! experimental { access_modifiers givens }
import "obs.malloy"
given: STATES :: string[]
#(access_filter) state_province in $STATES
source: counts is obs extend {}
`;

interface Case {
   label: string;
   files: Record<string, string>;
   queries: {
      name: string;
      malloy: string;
      givens?: Record<string, GivenValue>;
      /** `rollup` when it must answer from the rollup, `live`, or `denied`. */
      expect: "rollup" | "live" | "denied";
      /** Another model it answers the same way in, served. */
      alsoIn?: string;
      /** Set to skip the case with `it.todo`, saying what it waits on. */
      todo?: string;
   }[];
   /** The rollup's verdict: `serves`, or the reason it is live. */
   verdict: "serves" | "unreachable" | "row_level_gate";
}

const CASES: Case[] = [
   {
      label: "an extension in another file, the only source the index publishes",
      files: {
         "m.malloy": `source: t2 is duckdb.table('orders.csv') extend {
  #(rollup) grain=["region"]
  measure: total is amount.sum()
}
`,
         "ext.malloy": `import "m.malloy"
source: t3 is t2 extend { dimension: loud_region is upper(region) }
`,
         "index.malloy": `import "ext.malloy"\nexport { t3 }\n`,
         "orders.csv": ORDERS,
      },
      queries: [
         {
            name: "t3 by region",
            malloy: "run: t3 -> { group_by: region; aggregate: total }",
            expect: "rollup",
         },
         {
            name: "t3 by its own dimension over the grain",
            malloy: "run: t3 -> { group_by: loud_region; aggregate: total }",
            expect: "rollup",
         },
      ],
      verdict: "serves",
   },
   {
      label: "an extension over a gated curated base, and the base beside a file reading its internal column",
      files: {
         "base.malloy": GATED_OBS_BASE,
         "obs.malloy": OBS,
         "index.malloy": `##! experimental { access_modifiers givens }
import "base.malloy"
import "obs.malloy"
export { obs, obs_base }
`,
         "obs.csv": OBSERVATIONS,
         "species.csv": SPECIES,
      },
      queries: [
         {
            name: "obs by season and state, for a caller with the given",
            malloy:
               "run: obs -> { group_by: season_n, state_province; aggregate: birds }",
            givens: { STATES: ["US-NY"] },
            expect: "rollup",
         },
         {
            name: "obs by season and state, for a caller without it",
            malloy:
               "run: obs -> { group_by: season_n, state_province; aggregate: birds }",
            expect: "denied",
         },
         {
            name: "obs_base by season and state, for a caller with the given",
            malloy:
               "run: obs_base -> { group_by: season_n, state_province; aggregate: birds }",
            givens: { STATES: ["CA-ON", "US-NY"] },
            expect: "rollup",
            todo: "waits on the importer-routing follow-up: obs.malloy is not retargeted, so the variant does not compile",
         },
      ],
      verdict: "serves",
   },
   {
      label: "a gate on the extension alone, over an ungated base",
      files: {
         "base.malloy": OBS_BASE,
         "obs.malloy": OBS,
         "domains.malloy": DOMAINS,
         "index.malloy": `##! experimental { access_modifiers givens }
import "domains.malloy"
export { counts }
`,
         "obs.csv": OBSERVATIONS,
         "species.csv": SPECIES,
      },
      queries: [
         {
            name: "counts by season and state, for a caller with the given",
            malloy:
               "run: counts -> { group_by: season_n, state_province; aggregate: birds }",
            givens: { STATES: ["US-NY"] },
            expect: "live",
            alsoIn: "domains.malloy",
         },
         {
            name: "counts by season and state, for a caller without it",
            malloy:
               "run: counts -> { group_by: season_n, state_province; aggregate: birds }",
            expect: "denied",
         },
      ],
      verdict: "row_level_gate",
   },
   {
      label: "a source re-exported through an intermediate file",
      files: {
         "m.malloy": `source: t2 is duckdb.table('orders.csv') extend {
  #(rollup) grain=["region"]
  measure: total is amount.sum()
}
`,
         "mid.malloy": `import "m.malloy"\nexport { t2 }\n`,
         "index.malloy": `import "mid.malloy"\nexport { t2 }\n`,
         "orders.csv": ORDERS,
      },
      queries: [
         {
            name: "t2 by region",
            malloy: "run: t2 -> { group_by: region; aggregate: total }",
            expect: "rollup",
         },
      ],
      verdict: "serves",
   },
   {
      label: "a source that reads the base only as a query's input",
      files: {
         "m.malloy": `source: t2 is duckdb.table('orders.csv') extend {
  #(rollup) grain=["region"]
  measure: total is amount.sum()
}
`,
         "q.malloy": `import "m.malloy"
source: by_region is t2 -> { group_by: region; aggregate: total }
`,
         "index.malloy": `import "q.malloy"\nexport { by_region }\n`,
         "orders.csv": ORDERS,
      },
      queries: [
         {
            name: "by_region",
            malloy: "run: by_region -> { group_by: region, total }",
            expect: "live",
         },
      ],
      verdict: "unreachable",
   },
];

function rowsOf(o: Outcome | undefined): Record<string, unknown>[] {
   return o && "answer" in o ? o.answer.rows : [];
}

for (const c of CASES) {
   describe(`a rollup through a curated index.malloy: ${c.label}`, () => {
      let restore: () => void;
      let loader: Awaited<ReturnType<typeof loadFixture>> | undefined;
      let fixture: LoadedFixture | undefined;
      const live: Record<string, Outcome> = {};
      const served: Record<string, Outcome> = {};
      const servedElsewhere: Record<string, Outcome> = {};

      beforeAll(async () => {
         restore = installSettings({ env: {} }).restore;
         await freshLoadPool();
         loader = await loadFixture(c.files);
         for (const q of c.queries) {
            live[q.name] = await loader.run("index.malloy", q.malloy, q.givens);
         }
         fixture = await loader.bind({ includeRollups: true });
         for (const q of c.queries) {
            served[q.name] = await fixture.run(
               "index.malloy",
               q.malloy,
               q.givens,
            );
            if (q.alsoIn) {
               servedElsewhere[q.name] = await fixture.run(
                  q.alsoIn,
                  q.malloy,
                  q.givens,
               );
            }
         }
      }, 600_000);

      afterAll(async () => {
         await fixture?.dispose();
         await loader?.dispose().catch(() => {});
         restore?.();
         await freshLoadPool();
      });

      it("builds the rollup", () => {
         expect(fixture?.buildErrors).toEqual({});
         expect(fixture?.built.map((b) => b.name)).toHaveLength(1);
      });

      for (const q of c.queries) {
         if (q.todo) {
            it.todo(`${q.name}: ${q.todo}`);
            continue;
         }
         it(`${q.name}: ${q.expect === "rollup" ? "answers from the rollup, equal to live" : q.expect === "denied" ? "is refused, as live refuses it" : "answers live"}`, () => {
            const before = live[q.name];
            const after = served[q.name];
            if (q.expect === "denied") {
               expect(before && "error" in before ? before.error : "").toMatch(
                  /Access denied/,
               );
               expect(after && "error" in after ? after.error : "").toBe(
                  before && "error" in before ? before.error : "",
               );
               return;
            }
            expect(before && "answer" in before && before.answer.servedBy).toBe(
               "live",
            );
            expect(after && "answer" in after && after.answer.servedBy).toBe(
               q.expect,
            );
            expect(rowsOf(after).length).toBeGreaterThan(0);
            expect(
               rowDifference(rowsOf(before), rowsOf(after)),
            ).toBeUndefined();
            if (q.alsoIn) {
               const there = servedElsewhere[q.name];
               expect(there && "answer" in there && there.answer.servedBy).toBe(
                  q.expect,
               );
            }
         });
      }

      it(`the rollup's verdict is ${c.verdict}, as the router answers`, () => {
         const verdicts = fixture?.pkg
            .materialization()
            .serveVerdicts()
            .filter((v) => v.origin === "rollup")
            .map((v) => (v.verdict === "serves" ? "serves" : v.reason));
         expect(verdicts).toEqual([c.verdict]);
         const fromRollup = c.queries.some((q) => {
            const o = served[q.name];
            return !!o && "answer" in o && o.answer.servedBy === "rollup";
         });
         expect(fromRollup).toBe(c.verdict === "serves");
      });
   });
}
