// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored table of a DuckDB source compares its strings as the source does:
 * a column under `NOCASE` is judged by its instance, as its filters are, and
 * a byte-exact one is served from a database where nothing is defined with a
 * `COLLATE`. Each query is answered live before the build
 * and again after it, through the real package path: every answer must equal
 * live's exactly, and must have been answered as the shape says.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   type Outcome as FixtureOutcome,
} from "../../../src/test_helpers/conformance/package_runner";
import { installSettings } from "../../../src/test_helpers/settings_env";

/** The path report's reason for a query the served copy declines. */
const DECLINED = "COMPARISON_SEMANTICS";

/** Each value, and each case-insensitive group, has its own count. */
const DUCKDB_VALUES: [string, number][] = [
   ["apple", 1],
   ["Apple", 2],
   ["banana", 3],
   ["Banana", 5],
   ["cherry", 4],
];

const duckdbRows = (collate: string) => {
   let id = 0;
   const rows = DUCKDB_VALUES.flatMap(([v, n]) =>
      Array.from({ length: n }, () => `(${++id}, '${v}')`),
   );
   return `duckdb.sql("""
  SELECT CAST(id AS BIGINT) AS id, v${collate} AS v
  FROM (VALUES ${rows.join(", ")}) AS t(id, v)
""")`;
};

/** A model each, so a database each. */
const DUCKDB_MODELS = {
   nocase_m: `##! experimental { persistence }
#(materialize) name="nocase_m"
source: nocase_m is ${duckdbRows(" COLLATE NOCASE")} extend {
  primary_key: id
  measure: n is count()
}
`,
   bytes_m: `##! experimental { persistence }
#(materialize) name="bytes_m"
source: bytes_m is ${duckdbRows("")} extend {
  primary_key: id
  measure: n is count()
}
`,
};

const DUCKDB_SHAPES: { query: string; served: boolean }[] = [
   { query: "run: nocase_m -> { group_by: v }", served: false },
   { query: "run: nocase_m -> { group_by: v; aggregate: n }", served: false },
   { query: "run: nocase_m -> { aggregate: d is count(v) }", served: false },
   // Its source is its author's own SQL, which counts as comparing text here.
   { query: "run: nocase_m -> { aggregate: n }", served: false },
   { query: "run: bytes_m -> { group_by: v }", served: true },
   { query: "run: bytes_m -> { group_by: v; aggregate: n }", served: true },
   { query: "run: bytes_m -> { aggregate: lo is min(v) }", served: true },
];

describe("a stored copy of a DuckDB source answers a NOCASE string as its source does", () => {
   let restore = () => {};
   const loaders: Awaited<ReturnType<typeof loadFixture>>[] = [];
   const fixtures: LoadedFixture[] = [];
   const live = new Map<string, FixtureOutcome>();
   const served = new Map<string, FixtureOutcome>();

   beforeAll(async () => {
      restore = installSettings({
         env: {},
      }).restore;
      await freshLoadPool();
      for (const [source, model] of Object.entries(DUCKDB_MODELS)) {
         const loader = await loadFixture({ "m.malloy": model });
         loaders.push(loader);
         const shapes = DUCKDB_SHAPES.filter((s) => s.query.includes(source));
         for (const s of shapes) {
            live.set(s.query, await loader.run("m.malloy", s.query));
         }
         const fixture = await loader.bind();
         fixtures.push(fixture);
         for (const s of shapes) {
            served.set(s.query, await fixture.run("m.malloy", s.query));
         }
      }
   });

   afterAll(async () => {
      for (const f of fixtures) await f.dispose();
      for (const l of loaders) await l.dispose().catch(() => {});
      restore();
      await freshLoadPool();
   });

   it("builds every stored table", () => {
      for (const f of fixtures) expect(f.buildErrors).toEqual({});
   });

   for (const s of DUCKDB_SHAPES) {
      it(`${s.query}: ${s.served ? "served from the copy" : "answered live"}, equal to live`, () => {
         const l = live.get(s.query)!;
         const got = served.get(s.query)!;
         if ("error" in l) throw new Error(`live failed: ${l.error}`);
         if ("error" in got) throw new Error(`served failed: ${got.error}`);
         expect(JSON.stringify(got.answer.rows)).toBe(
            JSON.stringify(l.answer.rows),
         );
         if (s.served) {
            expect(got.answer.via).toBe("served_copy");
         } else {
            expect(got.answer.servedBy).toBe("live");
            expect(got.answer.servedSkip?.reason).toBe(DECLINED);
         }
      });
   }
});
