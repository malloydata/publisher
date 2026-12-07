// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a call answered from an extract's copy must keep of the call as live
 * answers it, built by a standalone run and served through the real package
 * path (extract_runner.ts):
 *
 * - a view target's call takes its source's `#(filter)` values, as live
 *   does, in the REST form and as text.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL, for the managed catalog.
 */

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import {
   type ExtractEnvironment,
   openExtractEnvironment,
} from "../../../src/test_helpers/conformance/extract_runner";

setDefaultTimeout(300_000);

const URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

const ROWS = `duckdb.sql("SELECT 1 AS id, 'a' AS region UNION ALL SELECT 2, 'b' UNION ALL SELECT 3, 'b'")`;

/** `s -> v`, a view target when `extract`, with a `#(filter)` on its source. */
const FILTERED = (extract: boolean) => `#(filter) dimension=region type=equal
source: s is ${ROWS} extend {
  ${extract ? '#(extract) into="credible.s_v"' : ""}
  view: v is { group_by: region; aggregate: n is count() }
}
`;

describe.skipIf(!URL)("an extract's copy answers a call as live does", () => {
   let x: ExtractEnvironment;

   beforeAll(async () => {
      x = await openExtractEnvironment({ postgresUrl: URL! });
      expect(await x.addPackage("live", { "m.malloy": FILTERED(false) })).toBe(
         undefined,
      );
      expect(await x.addPackage("ext", { "m.malloy": FILTERED(true) })).toBe(
         undefined,
      );
      expect((await x.build("ext")).status).toBe("MANIFEST_FILE_READY");
   });

   afterAll(async () => {
      await x?.close();
   });

   const rowsOf = async (
      pkg: string,
      query: string,
      request: Record<string, unknown>,
   ) => {
      const outcome = await x.run(pkg, "m.malloy", query, undefined, request);
      if (!("answer" in outcome) || !outcome.answer) {
         throw new Error(`${pkg}: ${JSON.stringify(outcome)}`);
      }
      return (outcome.answer.rows as Record<string, unknown>[]).map((r) => ({
         region: r.region,
         n: Number(r.n),
      }));
   };

   it("applies a view target's #(filter) values, in the REST form and as text", async () => {
      for (const [query, request] of [
         ["", { sourceName: "s", queryName: "v" }],
         ["run: s -> v", {}],
      ] as const) {
         const filtered = { ...request, filterParams: { region: "a" } };
         const live = await rowsOf("live", query, filtered);
         expect(live).toEqual([{ region: "a", n: 1 }]);
         expect([query, await rowsOf("ext", query, filtered)]).toEqual([
            query,
            live,
         ]);
      }
   });
});
