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
 * The walk across files is bounded and cycle-safe.
 */

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { derivePackagePlan } from "./build_plan";
import { passThroughCopies } from "./stored_base_copy";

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

describe("the pass-through copies between a model and a #@ persist base's file", () => {
   // Malloy refuses an import cycle, so the walk's guard is checked on the
   // text alone: `b` and `x` import each other.
   it("visits each file once when files import each other", async () => {
      const texts: Record<string, string> = {
         "/pkg/m.malloy": 'import "b.malloy"\n',
         "/pkg/b.malloy": 'import "x.malloy"\nimport "a.malloy"\n',
         "/pkg/x.malloy": 'import "b.malloy"\n',
      };
      const reads: string[] = [];
      const out = await passThroughCopies(
         new Map([["/pkg/a.malloy", "file:///pkg/a.malloy.copy.malloy"]]),
         new Set(["/pkg/a.malloy"]),
         "/pkg/m.malloy",
         "k",
         async (url) => {
            reads.push(url.pathname);
            return texts[url.pathname];
         },
         (file, key) => `file://${file}.${key}.copy.malloy`,
      );
      expect([...out.keys()]).toEqual(["/pkg/b.malloy"]);
      expect(out.get("/pkg/b.malloy")?.text).toContain(
         "./a.malloy.copy.malloy",
      );
      expect(reads.filter((r) => r === "/pkg/b.malloy").length).toBeLessThan(3);
   });
});
