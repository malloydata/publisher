// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored table of a DuckDB source compares its strings as the source does:
 * a column under `NOCASE` is judged by its instance, as its filters are, and
 * a byte-exact one is served. Each query is answered live before the build
 * and again after it, through the real package path: every answer must equal
 * live's exactly, and must have been answered as the shape says.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   freshLoadPool,
   loadFixture,
   type Outcome as FixtureOutcome,
} from "../../../src/test_helpers/conformance/package_runner";
import { installSettings } from "../../../src/test_helpers/settings_env";

/** The path report's code for a query the served copy declines. */
const DECLINED = "NOT_SERVED";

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

const DUCKDB_MODEL = `##! experimental { persistence }
#(materialize) name="nocase_m"
source: nocase_m is ${duckdbRows(" COLLATE NOCASE")} extend {
  primary_key: id
  measure: n is count()
}

#(materialize) name="bytes_m"
source: bytes_m is ${duckdbRows("")} extend {
  primary_key: id
  measure: n is count()
}
`;

const DUCKDB_SHAPES: { query: string; served: boolean }[] = [
   { query: "run: nocase_m -> { group_by: v }", served: false },
   { query: "run: nocase_m -> { group_by: v; aggregate: n }", served: false },
   { query: "run: nocase_m -> { aggregate: d is count(v) }", served: false },
   { query: "run: nocase_m -> { aggregate: n }", served: true },
   { query: "run: bytes_m -> { group_by: v }", served: true },
   { query: "run: bytes_m -> { group_by: v; aggregate: n }", served: true },
   { query: "run: bytes_m -> { aggregate: lo is min(v) }", served: true },
];

describe("a stored copy of a DuckDB source answers a NOCASE string as its source does", () => {
   let restore = () => {};
   let loader: Awaited<ReturnType<typeof loadFixture>>;
   let fixture: Awaited<ReturnType<typeof loader.bind>>;
   const live = new Map<string, FixtureOutcome>();
   const served = new Map<string, FixtureOutcome>();

   beforeAll(async () => {
      restore = installSettings({
         env: {},
      }).restore;
      await freshLoadPool();
      loader = await loadFixture({ "m.malloy": DUCKDB_MODEL });
      for (const s of DUCKDB_SHAPES) {
         live.set(s.query, await loader.run("m.malloy", s.query));
      }
      fixture = await loader.bind();
      for (const s of DUCKDB_SHAPES) {
         served.set(s.query, await fixture.run("m.malloy", s.query));
      }
   });

   afterAll(async () => {
      await fixture?.dispose();
      await loader?.dispose().catch(() => {});
      restore();
      await freshLoadPool();
   });

   it("builds every stored table", () => {
      expect(fixture.buildErrors).toEqual({});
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
