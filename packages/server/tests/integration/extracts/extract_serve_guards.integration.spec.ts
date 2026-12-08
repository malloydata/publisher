// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a call answered from an extract's copy must keep of the call as live
 * answers it, built by a standalone run and served through the real package
 * path (extract_runner.ts):
 *
 * - a view target's call takes its source's `#(filter)` values, as live
 *   does, in the REST form and as text;
 * - a caller may not write the re-root marker, however escaped, so no
 *   query of theirs takes a target's live drill metadata;
 * - a call refused for naming a view target is refused only once the gates
 *   admit the caller: a denied caller hears the gate's 403, never the
 *   target.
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

/** A named query target, and a source a caller may read. */
const MARKED = `source: s is ${ROWS}
#(extract) into="credible.q"
query: q is s -> { where: region = 'b'; group_by: region; aggregate: n is count() }
`;

/** A view target, a locked extension and an open one. */
const GATED = `source: s is ${ROWS} extend {
  #(extract) into="credible.lv"
  view: v is { group_by: region; aggregate: n is count() }
}
#(authorize) false
source: locked is s extend {}
source: open is s extend {}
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
      expect(await x.addPackage("mk", { "m.malloy": MARKED })).toBe(undefined);
      expect(await x.addPackage("gated", { "m.malloy": GATED })).toBe(
         undefined,
      );
      for (const pkg of ["ext", "mk", "gated"]) {
         expect((await x.build(pkg)).status).toBe("MANIFEST_FILE_READY");
      }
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

   it("refuses a caller's re-root marker, however escaped, and answers the target's own calls", async () => {
      const marker = "publisher-extract-reroot credible.q";
      for (const literal of [
         `'${marker}'`,
         `"${marker}"`,
         `'publisher-e\\xtract-reroot credible.q'`,
         `'publisher\\u002Dextract-reroot credible.q'`,
         `'PUBLISHER-EXTRACT-REROOT credible.q'`,
      ]) {
         const query = `run: s -> { where: ${literal} = ${literal}; group_by: region; aggregate: n is count() }`;
         const outcome = await x.run("mk", "m.malloy", query, undefined, {});
         expect([
            literal,
            "error" in outcome ? outcome.error : "answered",
         ]).toEqual([
            literal,
            "A query may not write publisher-extract-reroot: that marker is the extracts compile's own",
         ]);
      }
      expect(await rowsOf("mk", "run: q", {})).toEqual([{ region: "b", n: 2 }]);
      expect(
         await rowsOf("mk", "run: q + { where: region = 'b' }", {}),
      ).toEqual([{ region: "b", n: 2 }]);
   });

   it("answers a refused view call's gate first, and the refusal only once the gate admits it", async () => {
      const errorOf = async (
         query: string,
         request: Record<string, unknown>,
      ) => {
         const outcome = await x.run(
            "gated",
            "m.malloy",
            query,
            undefined,
            request,
         );
         return "error" in outcome ? outcome.error : "answered";
      };
      for (const [query, request] of [
         ["run: locked -> v", {}],
         ["", { sourceName: "locked", queryName: "v" }],
      ] as const) {
         expect(await errorOf(query, request)).toBe(
            'Access denied for source "locked".',
         );
      }
      for (const [query, request] of [
         ["run: open -> v", {}],
         ["", { sourceName: "open", queryName: "v" }],
      ] as const) {
         expect(await errorOf(query, request)).toStartWith(
            "EXTRACT_REFINEMENT_REFUSED: the extract into credible.lv (view s.v in m.malloy) cannot answer: a refinement of it cannot be answered from its stored copy (open -> v calls it through open, which is not s",
         );
      }
      expect(await rowsOf("gated", "run: s -> v", {})).toEqual([
         { region: "b", n: 2 },
         { region: "a", n: 1 },
      ]);
   });
});
