// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A persisted view whose model reaches a stored base only through another
 * file's refinement (`m` imports `ord2` from `b`, whose `ord2` extends
 * `orders` from `a`), as 0.24.x planned it:
 *
 *  - over a `#@ persist` `orders`, the view builds over `orders`' table
 *    (each file between is copied with its import pointed at the next copy);
 *  - over a `#(materialize)` `orders`, the view is refused
 *    (`upstream_table_unusable`) and answered live, never recomputing it.
 *
 * At any number of files between: a `#(materialize)` base is refused however
 * far away it is, and a `#@ persist` base is read through up to
 * `PASS_THROUGH_DEPTH - 1` files between, past which the view is refused
 * with its own reason. The walk is cycle-safe.
 */

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { derivePackagePlan } from "./build_plan";
import { PASS_THROUGH_DEPTH, passThroughCopies } from "./stored_base_copy";
import { fileURLToPath, pathToFileURL } from "url";
import { testFilePath, testFileURL } from "../../../test_helpers/test_file_url";

const packages = planPackages();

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

async function outcome(files: Record<string, string>) {
   const { c } = await packages.plan(files);
   const plan = derivePackagePlan(c, null).plan;
   const view = Object.values(c.tables).find(
      (t) => t.source.name === "s__v__view",
   ) as { overStoredBase?: { upstreamSourceIDs?: string[] } } | undefined;
   return {
      planned: view !== undefined,
      over:
         view?.overStoredBase?.upstreamSourceIDs?.map(
            (id) => id.split("@")[0],
         ) ?? null,
      refused: Object.values(plan?.refusedSources ?? {})
         .filter((r) => r.name === "s__v__view")
         .map((r) => r.reason),
   };
}

describe("a persisted view over a stored base reached only through another file's refinement", () => {
   const B = `##! experimental { persistence }
import { orders } from "a.malloy"
source: ord2 is orders extend { dimension: c2 is cat }
`;

   it("builds over a #@ persist base's table, as on 0.24.x", async () => {
      expect(
         await outcome({
            "a.malloy": A("#@ persist"),
            "b.malloy": B,
            "m.malloy": VIEW('import { ord2 } from "b.malloy"', "ord2"),
         }),
      ).toEqual({ planned: true, over: ["orders"], refused: [] });
   });

   it("refuses a view over a #(materialize) base, as on 0.24.x", async () => {
      expect(
         await outcome({
            "a.malloy": A("#(materialize)"),
            "b.malloy": B,
            "m.malloy": VIEW('import { ord2 } from "b.malloy"', "ord2"),
         }),
      ).toEqual({
         planned: false,
         over: null,
         refused: ["upstream_table_unusable"],
      });
   });

   it("follows a longer chain of files (m, c, b, a)", async () => {
      expect(
         await outcome({
            "a.malloy": A("#@ persist"),
            "b.malloy": B,
            "c.malloy": `##! experimental { persistence }
import { ord2 } from "b.malloy"
source: ord3 is ord2 extend { dimension: c3 is cat }
`,
            "m.malloy": VIEW('import { ord3 } from "c.malloy"', "ord3"),
         }),
      ).toEqual({ planned: true, over: ["orders"], refused: [] });
   });
});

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

describe("a persisted view over a stored base several files away", () => {
   const most = PASS_THROUGH_DEPTH - 1;
   for (const n of [2, 9]) {
      it(`refuses a view over a #(materialize) base ${n} files away`, async () => {
         expect(await outcome(chain(n, "#(materialize)"))).toEqual({
            planned: false,
            over: null,
            refused: ["upstream_table_unusable"],
         });
      });
   }

   for (const n of [2, most]) {
      it(`builds over a #@ persist base's table ${n} files away`, async () => {
         expect(await outcome(chain(n, "#@ persist"))).toEqual({
            planned: true,
            over: ["orders"],
            refused: [],
         });
      });
   }

   it(`refuses a #@ persist base ${most + 1} files away, saying why`, async () => {
      const { c } = await packages.plan(chain(most + 1, "#@ persist"));
      const refusal = Object.values(
         derivePackagePlan(c, null).plan?.refusedSources ?? {},
      ).find((r) => r.name === "s__v__view");
      expect(refusal?.reason).toBe("upstream_table_unusable");
      expect(refusal?.message).toContain(
         `'orders' through more than ${most} files of imports`,
      );
   });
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
      });
   });

   it("still refuses one that joins a #(materialize) base files away", async () => {
      expect(
         await outcome(
            files(`duckdb.sql("SELECT 'a' AS cat, 1.5 AS amt") extend {
  join_one: j is o2 with cat
}`),
         ),
      ).toEqual({
         planned: false,
         over: null,
         refused: ["upstream_table_unusable"],
      });
   });
});

describe("a persisted view on an extension of a stored source over a base files away", () => {
   const files = (n: number, t: string) => {
      const f = chain(n, "#(materialize)");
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
   for (const n of [1, 2]) {
      it(`builds over the stored source it extends, ${n} files from the base`, async () => {
         expect(
            await outcome(files(n, '#(materialize) name="tr_t"\n')),
         ).toEqual({ planned: true, over: ["t"], refused: [] });
      });
      it(`refuses it when that source has no table, ${n} files from the base`, async () => {
         expect(await outcome(files(n, ""))).toEqual({
            planned: false,
            over: null,
            refused: ["upstream_table_unusable"],
         });
      });
   }
});

describe("the pass-through copies between a model and a #@ persist base's file", () => {
   // Malloy refuses an import cycle, so the walk's guard is checked on the
   // text alone: `b` and `x` import each other.
   it("visits each file once when files import each other", async () => {
      const m = testFilePath("pkg", "m.malloy");
      const a = testFilePath("pkg", "a.malloy");
      const b = testFilePath("pkg", "b.malloy");
      const x = testFilePath("pkg", "x.malloy");
      const texts = new Map([
         [m, 'import "b.malloy"\n'],
         [b, 'import "x.malloy"\nimport "a.malloy"\n'],
         [x, 'import "b.malloy"\n'],
      ]);
      const reads: string[] = [];
      const out = await passThroughCopies(
         new Map([[a, testFileURL("pkg", "a.malloy.copy.malloy")]]),
         new Set([a]),
         m,
         "k",
         async (url) => {
            const file = fileURLToPath(url);
            reads.push(file);
            return texts.get(file);
         },
         (file, key) => pathToFileURL(`${file}.${key}.copy.malloy`).href,
      );
      expect([...out.keys()]).toEqual([b]);
      expect(out.get(b)?.text).toContain("./a.malloy.copy.malloy");
      expect(reads.filter((r) => r === b)).toHaveLength(1);
   });

   it("reads each file once, though layers of files share their imports", async () => {
      // Seven layers of six files, each importing every file of the next
      // layer, none reaching a base: each is read once and given up on once.
      const layers = 7;
      const width = 6;
      const fileOf = (l: number, i: number) =>
         testFilePath("pkg", `l${l}_${i}.malloy`);
      const texts = new Map<string, string>();
      const m = testFilePath("pkg", "m.malloy");
      const importsOfLayer = (l: number) =>
         Array.from({ length: width }, (_, i) => `import "l${l}_${i}.malloy"`)
            .join("\n")
            .concat("\n");
      texts.set(m, importsOfLayer(0));
      for (let l = 0; l < layers; l++) {
         for (let i = 0; i < width; i++) {
            texts.set(
               fileOf(l, i),
               l + 1 < layers ? importsOfLayer(l + 1) : "",
            );
         }
      }
      const reads = new Map<string, number>();
      const a = testFilePath("pkg", "a.malloy");
      await passThroughCopies(
         new Map([[a, testFileURL("pkg", "a.malloy.copy.malloy")]]),
         new Set([a]),
         m,
         "k",
         async (url) => {
            const file = fileURLToPath(url);
            reads.set(file, (reads.get(file) ?? 0) + 1);
            return texts.get(file);
         },
         (file, key) => pathToFileURL(`${file}.${key}.copy.malloy`).href,
      );
      expect(Math.max(...reads.values())).toBe(1);
      expect(reads.size).toBe(layers * width + 1);
   });

   it("makes a copy again when a later path reaches it with more depth to spare", async () => {
      // `m` reaches `x` first at the end of a long chain, where `x`'s import
      // of `y` (and so `a2`) is cut short, then directly: the direct path
      // copies `x` again, reaching both bases.
      const p = (f: string) => testFilePath("pkg", f);
      const long = Array.from(
         { length: PASS_THROUGH_DEPTH - 2 },
         (_, i) => `l${i}.malloy`,
      );
      const texts = new Map<string, string>([
         [p("m.malloy"), `import "${long[0]}"\nimport "x.malloy"\n`],
         [p("x.malloy"), `import "a1.malloy"\nimport "y.malloy"\n`],
         [p("y.malloy"), `import "a2.malloy"\n`],
      ]);
      long.forEach((f, i) =>
         texts.set(p(f), `import "${long[i + 1] ?? "x.malloy"}"\n`),
      );
      const copies = new Map([
         [p("a1.malloy"), testFileURL("pkg", "a1.copy.malloy")],
         [p("a2.malloy"), testFileURL("pkg", "a2.copy.malloy")],
      ]);
      const out = await passThroughCopies(
         copies,
         new Set(copies.keys()),
         p("m.malloy"),
         "k",
         async (url) => texts.get(fileURLToPath(url)),
         (file, key) => pathToFileURL(`${file}.${key}.copy.malloy`).href,
      );
      expect([...(out.get(p("x.malloy"))?.reaches ?? [])].sort()).toEqual(
         [...copies.values()].sort(),
      );
   });
});
