// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A downstream (a persisted view, a rollup) whose model reaches a stored base
 * only through another file's refinement (`m` imports `ord2` from `b`, whose
 * `ord2` extends `orders` from `a`) is refused (`upstream_table_unusable`)
 * and answered live, however many files are between, under either spelling
 * of the base (`#(materialize)` or `#(materialize)`): its build re-roots only the
 * files its own model imports, so it cannot read that table, and it never
 * recomputes the base from raw.
 */

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { derivePackagePlan } from "./build_plan";

const packages = planPackages();

const SPELLINGS = ["#(materialize)", "#(materialize)"];

const THROUGH = "only through another file's import";

const A = (spelling: string) => `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 'a' AS cat, 1.5 AS amt")
${spelling} name="tr_orders"
source: orders is raw -> { select: cat, amt }
`;

const VIEW = (
   importLine: string,
   base: string,
) => `##! experimental { persistence }
${importLine}
source: s is ${base} extend {
  #(materialize) name="tr_v"
  view: v is { group_by: cat; aggregate: t is amt.sum() }
}
`;

const ROLLUP = (
   importLine: string,
   base: string,
) => `##! experimental { persistence }
${importLine}
source: rolled is ${base} extend {
  #(rollup) grain=["cat"]
  measure: total is amt.sum()
}
`;

const B = `##! experimental { persistence }
import { orders } from "a.malloy"
source: ord2 is orders extend { dimension: c2 is cat }
`;

/** A downstream's outcome, by its build source's name (a prefix for a rollup). */
async function outcome(files: Record<string, string>, name = "s__v__view") {
   const { c } = await packages.plan(files);
   const plan = derivePackagePlan(c, null).plan;
   const ours = (n: string) => n === name || n.startsWith(`${name}__`);
   const table = Object.values(c.tables).find((t) => ours(t.source.name)) as
      | {
           source: { sourceID: string };
           overStoredBase?: { upstreamSourceIDs?: string[] };
        }
      | undefined;
   const refusals = Object.values(plan?.refusedSources ?? {}).filter((r) =>
      ours(r.name),
   );
   return {
      planned:
         table !== undefined &&
         plan?.sources[table.source.sourceID] !== undefined,
      over:
         table?.overStoredBase?.upstreamSourceIDs?.map(
            (id) => id.split("@")[0],
         ) ?? null,
      refused: refusals.map((r): string => r.reason),
      through: refusals.some((r) => r.message.includes(THROUGH)),
   };
}

const REFUSED = {
   planned: false,
   over: null,
   refused: ["upstream_table_unusable"],
   through: true,
};

/** `orders` in `a`, then `n` files each extending the one before, then `m`. */
function chain(n: number, spelling: string): Record<string, string> {
   const files: Record<string, string> = { "a.malloy": A(spelling) };
   let prev = "a";
   let prevSource = "orders";
   for (let i = 1; i <= n; i++) {
      files[`f${i}.malloy`] = `##! experimental { persistence }
import { ${prevSource} } from "${prev}.malloy"
source: o${i} is ${prevSource} extend { dimension: c${i} is cat }
`;
      prev = `f${i}`;
      prevSource = `o${i}`;
   }
   files["m.malloy"] = VIEW(
      `import { ${prevSource} } from "${prev}.malloy"`,
      prevSource,
   );
   return files;
}

describe("a downstream over a stored base reached only through another file's refinement", () => {
   for (const spelling of SPELLINGS) {
      it(`builds a view over a ${spelling} base its model imports itself`, async () => {
         expect(
            await outcome({
               "a.malloy": A(spelling),
               "m.malloy": VIEW('import { orders } from "a.malloy"', "orders"),
            }),
         ).toEqual({
            planned: true,
            over: ["orders"],
            refused: [],
            through: false,
         });
      });

      it(`refuses a view over a ${spelling} base one file away`, async () => {
         expect(
            await outcome({
               "a.malloy": A(spelling),
               "b.malloy": B,
               "m.malloy": VIEW('import { ord2 } from "b.malloy"', "ord2"),
            }),
         ).toEqual(REFUSED);
      });

      for (const n of [2, 9]) {
         it(`refuses a view over a ${spelling} base ${n} files away`, async () => {
            expect(await outcome(chain(n, spelling))).toEqual(REFUSED);
         });
      }

      it(`refuses a view over a ${spelling} base it imports itself and also reads through another file`, async () => {
         // `s` extends `orders` from `a` and joins `ord2` from `b`: `b`'s
         // import of `a` is not re-rooted, so `ord2` would recompute
         // `orders` beside its table.
         expect(
            await outcome({
               "a.malloy": A(spelling),
               "b.malloy": B,
               "m.malloy": `##! experimental { persistence }
import { orders } from "a.malloy"
import { ord2 } from "b.malloy"
source: s is orders extend {
  join_one: o2 is ord2 on o2.cat = cat
  #(materialize) name="tr_v"
  view: v is { group_by: o2.c2; aggregate: t is amt.sum() }
}
`,
            }),
         ).toEqual(REFUSED);
      });

      it(`refuses a named query over a ${spelling} base it imports itself and also reads through another file`, async () => {
         expect(
            await outcome(
               {
                  "a.malloy": A(spelling),
                  "b.malloy": B,
                  "m.malloy": `##! experimental { persistence }
import { orders } from "a.malloy"
import { ord2 } from "b.malloy"
source: s is orders extend {
  join_one: o2 is ord2 on o2.cat = cat
}
#(materialize) name="tr_q"
query: q is s -> { group_by: o2.c2; aggregate: t is amt.sum() }
`,
               },
               "q__query",
            ),
         ).toEqual(REFUSED);
      });

      it(`refuses a rollup over a ${spelling} base one file away`, async () => {
         expect(
            await outcome(
               {
                  "a.malloy": A(spelling),
                  "b.malloy": B,
                  "m.malloy": ROLLUP('import { ord2 } from "b.malloy"', "ord2"),
               },
               "rolled",
            ),
         ).toEqual(REFUSED);
      });
   }
});

describe("a persisted view on a source with its own table, over a base files away", () => {
   const files = (sBody: string) => {
      const f = chain(2, "#(materialize)");
      delete f["m.malloy"];
      f["f2.malloy"] = f["f2.malloy"]!.replace(
         "dimension: c2 is cat }",
         "dimension: c2 is cat; primary_key: cat }",
      );
      f["m.malloy"] = `##! experimental { persistence }
import { o2 } from "f2.malloy"
#(materialize) name="tr_s"
source: s is ${sBody} extend {
  #(materialize) name="tr_v"
  view: v is { group_by: cat; aggregate: t is amt.sum() }
}
`;
      return f;
   };

   it("builds over its own table: what beneath it the chain reaches is never read", async () => {
      expect(await outcome(files("o2 -> { select: cat, amt }"))).toEqual({
         planned: true,
         over: ["s"],
         refused: [],
         through: false,
      });
   });

   it("still refuses one that joins a #(materialize) base files away", async () => {
      expect(
         await outcome(
            files(`duckdb.sql("SELECT 'a' AS cat, 1.5 AS amt") extend {
  join_one: j is o2 with cat
}`),
         ),
      ).toEqual(REFUSED);
   });
});

describe("a persisted view on an extension of a stored source over a base files away", () => {
   const files = (n: number, t: string, spelling: string) => {
      const f = chain(n, spelling);
      f["m.malloy"] = `##! experimental { persistence }
import { o${n} } from "f${n}.malloy"
${t}source: t is o${n} extend { dimension: x is cat }
source: s is t extend {
  #(materialize) name="tr_v"
  view: v is { group_by: cat; aggregate: tt is amt.sum() }
}
`;
      return f;
   };
   for (const spelling of SPELLINGS) {
      for (const n of [1, 2]) {
         it(`builds over the stored source it extends, ${n} files from a ${spelling} base`, async () => {
            expect(
               await outcome(
                  files(n, '#(materialize) name="tr_t"\n', spelling),
               ),
            ).toEqual({
               planned: true,
               over: ["t"],
               refused: [],
               through: false,
            });
         });
         it(`refuses it when that source has no table, ${n} files from a ${spelling} base`, async () => {
            expect(await outcome(files(n, "", spelling))).toEqual(REFUSED);
         });
      }
   }
});
