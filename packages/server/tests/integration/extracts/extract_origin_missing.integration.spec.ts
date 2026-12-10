// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * F-58: an extract whose query cannot compile against its origin (its table
 * is missing) has no columns to stand in for its copy, so every file that
 * reads its target fails to compile: the declaring file, and each file that
 * imports it. The load keeps each such file as a model that answers its
 * compile error, reports it on `/status` `loadErrors`, reports the extract
 * refused, and serves the rest of the package: a good extract beside it
 * builds and serves. Served through the real package path
 * (extract_runner.ts).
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

/** A package with a good extract, one over a missing table selecting `select`, and a file that imports it. */
const files = (prefix: string, select: string) => ({
   "good.malloy": `#(extract) into="credible.${prefix}_good"
source: good_x is duckdb.sql("SELECT 1 AS id, 'a' AS name") -> { select: * }
`,
   "bad.malloy": `#(extract) into="credible.${prefix}_bad"
source: missing_x is duckdb.table('main.no_such_table') -> { select: ${select} }
`,
   "user.malloy": `import "bad.malloy"
source: u is missing_x extend { measure: c is count() }
`,
   "other.malloy": `source: o is duckdb.sql("SELECT 2 AS id")
`,
});

/** The rows `query` answers, or what it failed with. */
async function rows(
   x: ExtractEnvironment,
   pkg: string,
   model: string,
   query: string,
): Promise<unknown> {
   const outcome = await x.run(pkg, model, query);
   return "answer" in outcome && outcome.answer ? outcome.answer.rows : outcome;
}

describe.skipIf(!URL)(
   "an extract over a missing origin table costs only the files that read its target",
   () => {
      let x: ExtractEnvironment;

      beforeAll(async () => {
         x = await openExtractEnvironment({ postgresUrl: URL! });
      });

      afterAll(async () => {
         await x?.close();
      });

      for (const [label, prefix, select] of [
         ["select: *", "star", "*"],
         ["explicit columns", "cols", "id, name"],
      ] as const) {
         it(`${label}: the package publishes, the good extract builds and serves, and each reader of the missing one answers its error`, async () => {
            expect(await x.addPackage(prefix, files(prefix, select))).toBe(
               undefined,
            );

            // The bad file and its importer are each a load error naming the
            // extract and the table; the package itself serves.
            const entry = x.loadErrors().find((e) => e.package === prefix);
            expect(entry?.stale).toBe(true);
            for (const file of ["bad.malloy", "user.malloy"]) {
               expect(entry?.message).toContain(`${file} is not served`);
            }
            expect(entry?.message).toContain(
               `credible.${prefix}_bad: extract-origin-incompatible`,
            );
            expect(entry?.message).toContain("no_such_table");
            expect(entry?.message).not.toContain("good.malloy");
            expect(entry?.message).not.toContain("other.malloy");

            // The missing one is refused on its own status.
            expect(await x.refusedCodes(prefix)).toEqual([
               "extract-origin-incompatible",
            ]);

            // A file that reads it answers its compile error, a 424, never
            // a 500 or rows.
            for (const [model, query] of [
               ["bad.malloy", "run: missing_x -> { select: * }"],
               ["user.malloy", "run: u -> { aggregate: c }"],
            ] as const) {
               const answer = await x.httpError(prefix, model, query);
               expect([model, answer?.status]).toEqual([model, 424]);
               expect(answer?.json.message).toContain("no_such_table");
            }

            // The rest serves: a file with no extract, and the good extract
            // once built.
            expect(
               await rows(
                  x,
                  prefix,
                  "other.malloy",
                  "run: o -> { select: id }",
               ),
            ).toEqual([{ id: 2 }]);
            expect((await x.build(prefix)).status).toBe("MANIFEST_FILE_READY");
            expect(
               await rows(
                  x,
                  prefix,
                  "good.malloy",
                  "run: good_x -> { select: name }",
               ),
            ).toEqual([{ name: "a" }]);
         });
      }
   },
);
