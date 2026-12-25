// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored source with a parameter default holds the default's rows (#3195).
 * A query that reads it with another argument is answered live, with the rows
 * live gave before the build, and the path report says why. One that reads it
 * at its default is answered from the table.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   freshLoadPool,
   loadFixture,
   type Answer,
} from "../../../src/test_helpers/conformance/package_runner";

afterAll(async () => {
   await freshLoadPool();
});

const BASE = `##! experimental { parameters givens }
given: g :: string is 'B'
source: raw is duckdb.sql("""
  SELECT * FROM (VALUES
    (1, 'A', 10), (2, 'A', 20), (3, 'B', 100), (4, 'B', 200), (5, 'C', 7)
  ) AS t(id, category, amount)
""")

#(materialize)
source: by_cat(cat::string is 'A') is raw extend {
  where: category = cat
  dimension: is_cat is category = cat
  measure: total is amount.sum()
}

#(materialize)
source: over(least::number is 50) is raw -> { select: * } extend {
  where: amount > least
}

#(materialize)
source: maybe(cat::string is null) is raw extend { where: category = (cat ?? 'A') }

#(materialize) freshness.fallback="refuse"
source: strict(cat::string is 'A') is raw extend { where: category = cat }

#(materialize)
source: own_name(cat::string is 'C') is by_cat(cat is 'B') extend { dimension: c is cat }

source: y is by_cat(cat is 'B') extend { dimension: twice is amount * 2 }
source: y_default is by_cat extend { dimension: twice is amount * 2 }
source: y_renamed is by_cat(cat is 'B')
source: y_joined is raw extend { join_one: b is by_cat(cat is 'B') on b.id = id }
source: y_nested is raw extend { join_one: j is y_joined on j.id = id }
source: y_query is by_cat(cat is 'B') -> { group_by: category; aggregate: total }
source: own_param(q::number is 0) is by_cat extend { where: amount > q }
source: same_name(cat::string is 'A') is by_cat(cat is 'B') extend { dimension: c is cat }
source: y_twice is y extend { dimension: thrice is amount * 3 }
source: y_again is y
source: y_twice_joined is raw extend { join_one: b is y_twice on b.id = id }
source: passes(q::string is 'A') is by_cat(cat is q) extend { dimension: k is id }
source: passes_joined is raw extend { join_one: b is passes(q is 'B') on b.id = id }
source: passes_b is passes(q is 'B') extend { dimension: kk is id }
query: named is by_cat(cat is 'B') -> { aggregate: total }
`;

const IMPORTED = `##! experimental { parameters givens }
import "base.malloy"
source: z is by_cat(cat is 'B') extend { dimension: twice is amount * 2 }
source: z_joined is raw extend { join_one: b is by_cat(cat is 'B') on b.id = id }
`;

const LIVE: [model: string, query: string][] = [
   ["base.malloy", "run: by_cat(cat is 'B') -> { group_by: id }"],
   ["base.malloy", "run: by_cat(cat is 'B') -> { aggregate: total }"],
   ["base.malloy", "run: by_cat(cat is $g) -> { group_by: id }"],
   ["base.malloy", "run: by_cat(cat is null) -> { aggregate: total }"],
   [
      "base.malloy",
      "run: by_cat(cat is 'B') extend { dimension: k is id } -> { group_by: k }",
   ],
   ["base.malloy", "run: over(least is 5) -> { group_by: id }"],
   ["base.malloy", "run: maybe(cat is 'B') -> { group_by: id }"],
   ["base.malloy", "run: own_name -> { group_by: id, c }"],
   ["base.malloy", "run: own_name(cat is 'B') -> { group_by: id, c }"],
   ["base.malloy", "run: y -> { group_by: id, twice, is_cat }"],
   ["base.malloy", "run: y_renamed -> { group_by: id }"],
   [
      "base.malloy",
      "run: y_joined -> { group_by: b.id; aggregate: n is count() }",
   ],
   ["base.malloy", "run: y_nested -> { group_by: j.b.id }"],
   ["base.malloy", "run: y_query -> { select: * }"],
   ["base.malloy", "run: same_name -> { group_by: id }"],
   ["base.malloy", "run: named"],
   [
      "base.malloy",
      "run: by_cat extend { join_cross: b is by_cat(cat is 'B') } -> { group_by: id, other is b.id }",
   ],
   [
      "base.malloy",
      "run: raw -> { extend: { join_one: b is by_cat(cat is 'B') on b.id = id } group_by: b.id }",
   ],
   ["m.malloy", "run: by_cat(cat is 'B') -> { group_by: id }"],
   ["m.malloy", "run: z -> { group_by: id, twice }"],
   ["m.malloy", "run: y_joined -> { group_by: b.id }"],
   ["m.malloy", "run: z_joined -> { group_by: b.is_cat }"],
];

/**
 * The compiler types a written `null` and a default one differently, so the
 * two are not known to be equal: live, with the same rows.
 */
LIVE.push(["base.malloy", "run: maybe(cat is null) -> { group_by: id }"]);

/**
 * The compiler keeps no argument over a second definition, so these fail when
 * answered live. The table must not answer them with its default's rows.
 */
const FAILS = [
   "run: y_twice -> { group_by: id }",
   "run: y_again -> { group_by: id }",
   "run: y_twice_joined -> { group_by: b.id }",
   "run: passes_joined -> { group_by: b.id }",
   "run: passes_b -> { group_by: id }",
];

const STORED: [model: string, query: string][] = [
   ["base.malloy", "run: by_cat -> { group_by: id }"],
   ["base.malloy", "run: by_cat(cat is 'A') -> { group_by: id }"],
   ["base.malloy", 'run: by_cat(cat is "A") -> { group_by: id }'],
   ["base.malloy", "run: over(least is 50) -> { group_by: id }"],
   ["base.malloy", "run: y_default -> { group_by: id, twice }"],
   ["base.malloy", "run: own_param(q is 15) -> { group_by: id }"],
   ["m.malloy", "run: by_cat -> { group_by: id }"],
   ["m.malloy", "run: by_cat(cat is 'A') -> { group_by: id }"],
];

describe("a stored source read with an argument", () => {
   let loader: Awaited<ReturnType<typeof loadFixture>>;
   let bound: Awaited<ReturnType<(typeof loader)["bind"]>>;
   const live = new Map<string, unknown>();

   const ask = async (
      on: Pick<typeof bound, "run">,
      model: string,
      query: string,
   ): Promise<Answer> => {
      const o = await on.run(model, query);
      if ("error" in o) throw new Error(`${query}: ${String(o.error)}`);
      return o.answer;
   };
   const rowsOf = (a: Answer) => a.rows.map((r) => JSON.stringify(r)).sort();

   beforeAll(async () => {
      loader = await loadFixture({ "base.malloy": BASE, "m.malloy": IMPORTED });
      for (const [model, query] of [...LIVE, ...STORED]) {
         live.set(`${model} ${query}`, rowsOf(await ask(loader, model, query)));
      }
      bound = await loader.bind();
   }, 100_000);

   afterAll(async () => {
      await loader?.dispose();
   });

   for (const [model, query] of LIVE) {
      it(`answers live: ${model} ${query}`, async () => {
         const a = await ask(bound, model, query);
         expect(rowsOf(a)).toEqual(live.get(`${model} ${query}`) as string[]);
         expect(a.servedBy).toBe("live");
      });
   }

   for (const [model, query] of STORED) {
      it(`answers from the table: ${model} ${query}`, async () => {
         const a = await ask(bound, model, query);
         expect(rowsOf(a)).toEqual(live.get(`${model} ${query}`) as string[]);
         expect(a.servedBy).toBe("materialized");
      });
   }

   for (const query of FAILS) {
      it(`fails as live does: ${query}`, async () => {
         const errorOf = async (on: Pick<typeof bound, "run">) => {
            const o = await on.run("base.malloy", query);
            return "error" in o ? String(o.error) : o.answer.rows;
         };
         const live = await errorOf(loader);
         expect(live).toContain("has no value supplied");
         expect(await errorOf(bound)).toEqual(live);
      });
   }

   it("answers live over a fresh table whose fallback is refuse", async () => {
      const at = async (query: string) => {
         const a = await ask(bound, "base.malloy", query);
         return { rows: a.rows, servedBy: a.servedBy };
      };
      expect(await at("run: strict -> { aggregate: n is count(id) }")).toEqual({
         rows: [{ n: 2 }],
         servedBy: "materialized",
      });
      expect(
         await at("run: strict(cat is 'C') -> { aggregate: n is count(id) }"),
      ).toEqual({ rows: [{ n: 1 }], servedBy: "live" });
   });

   it("says why in the path report", async () => {
      const a = await ask(bound, "base.malloy", "run: y -> { group_by: id }");
      expect(a.servedSkip).toEqual({
         reason: "GRAIN_TOO_COARSE",
         detail:
            "The query reads a stored source with arguments other than its defaults, whose rows its table holds, so it is answered live.",
      } as never);
   });
});
