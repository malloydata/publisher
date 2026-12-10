// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An include-shaped refinement whose parent shares a name with a stored
 * source it does not read, served from its own table.
 *
 * `b.malloy` declares `x is base include { public: * } extend { … }` over its
 * own, unstored `base`; `a.malloy` declares an unrelated stored source also
 * named `base`. `m.malloy` imports both (`x` alone from `b.malloy`). The
 * served copy leaves a refinement of a re-rooted source as written, and it
 * matched `x`'s parent by name, so `a.malloy`'s `base` made `x` look like a
 * reader of a re-rooted base: `x` was left as written and every query on it
 * in `m.malloy` answered live. The parent is now resolved in `x`'s own file
 * and compared by `sourceID`.
 *
 * Through a real package (plan, build, bind, the served copy's compile, the
 * router), on DuckDB.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../src/test_helpers/conformance/package_runner";

const DATA = {
   "deals.csv": "deal_id,region,amt\n1,a,10\n2,b,20\n3,a,30\n",
};

const FILES = {
   "a.malloy": `##! experimental { persistence }
#(materialize) name="a_base"
source: base is duckdb.table('deals.csv') -> { select: * }
`,
   "b.malloy": `##! experimental { persistence access_modifiers }
source: base is duckdb.table('deals.csv')
#(materialize) name="x_tbl"
source: x is base include { public: * } extend {
  measure: n is count()
}
`,
   "m.malloy": `##! experimental { persistence }
import "a.malloy"
import { x } from "b.malloy"
`,
};

const QUERIES = {
   x_in_m: {
      model: "m.malloy",
      query: "run: x -> { group_by: region; aggregate: n; order_by: region }",
   },
   x_in_b: {
      model: "b.malloy",
      query: "run: x -> { group_by: region; aggregate: n; order_by: region }",
   },
   base_in_m: {
      model: "m.malloy",
      query: "run: base -> { group_by: region; aggregate: c is count(); order_by: region }",
   },
};

/** Where an answer came from, and its rows as text. */
function answer(o: Outcome | undefined): { servedBy: string; rows: string } {
   if (!o) return { servedBy: "missing", rows: "" };
   if ("error" in o) return { servedBy: "error", rows: o.error };
   return {
      servedBy: o.answer.servedBy,
      rows: JSON.stringify(o.answer.rows, (_k, v: unknown) =>
         typeof v === "bigint" ? v.toString() : v,
      ),
   };
}

describe("an include-shaped refinement whose parent's name a stored source shares", () => {
   let restore: () => void;
   let loader: Awaited<ReturnType<typeof loadFixture>> | undefined;
   let fixture: LoadedFixture | undefined;
   const live: Record<string, Outcome> = {};
   const served: Record<string, Outcome> = {};
   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      loader = await loadFixture({ ...FILES, ...DATA });
      for (const [name, q] of Object.entries(QUERIES)) {
         live[name] = await loader.run(q.model, q.query);
      }
      fixture = await loader.bind();
      for (const [name, q] of Object.entries(QUERIES)) {
         served[name] = await fixture.run(q.model, q.query);
      }
   }, 600_000);
   afterAll(async () => {
      await fixture?.dispose();
      await loader?.dispose().catch(() => {});
      restore?.();
      await freshLoadPool();
   });

   it("built every table", () => {
      expect(fixture?.buildErrors).toEqual({});
   });

   for (const name of Object.keys(QUERIES)) {
      it(`answers ${name} from its table, equal to live`, () => {
         expect(answer(live[name]).servedBy).toBe("live");
         expect(answer(served[name])).toEqual({
            servedBy: "materialized",
            rows: answer(live[name]).rows,
         });
      });
   }
});
