// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored source with a parameter default, and a stored view on it, read
 * through every chain of up to four definitions (an extension, a rename, a
 * join, an import, a passed-on parameter), each with no argument, the default
 * and another one (#3195). With the tables bound, each query's rows, or its
 * error, are live's.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   freshLoadPool,
   loadFixture,
} from "../../../src/test_helpers/conformance/package_runner";
import {
   argumentChains,
   callsOf,
   chainFile,
} from "../../../src/test_helpers/argument_chains";

const RAW = {
   "a query": `duckdb.sql("""
  SELECT * FROM (VALUES (1, 'A'), (2, 'A'), (3, 'B'), (4, 'C')) AS t(id, category)
""")`,
   "a table": "duckdb.table('rows.csv')",
};
const ROWS = { "rows.csv": "id,category\n1,A\n2,A\n3,B\n4,C\n" };

for (const [over, raw] of Object.entries(RAW)) {
   const { chains, files } = argumentChains(raw);
   const QUERIES = chains.flatMap((c) =>
      callsOf(c).flatMap(({ call }) => [
         [
            chainFile(c.file),
            `run: ${call} -> { group_by: id, k is ${c.path}id, x is ${c.path}is_cat }`,
         ],
         [chainFile(c.file), `run: ${call} -> { group_by: k is ${c.path}id }`],
         [
            chainFile(c.file),
            `run: ${call} extend { dimension: z is 1 } -> { group_by: z, k is ${c.path}id }`,
         ],
         ...(c.joined ? [] : [[chainFile(c.file), `run: ${call} -> v`]]),
      ]),
   );

   describe(`a stored source and its stored view over ${over}, read through a chain of definitions`, () => {
      let loader: Awaited<ReturnType<typeof loadFixture>>;

      beforeAll(async () => {
         loader = await loadFixture({ ...files, ...ROWS });
      }, 100_000);
      afterAll(async () => {
         await loader?.dispose();
         await freshLoadPool();
      });

      it("answers each query, or refuses it, as live does", async () => {
         const read = async (on: Pick<typeof loader, "run">) => {
            const out = new Map<string, { answer: string; servedBy: string }>();
            for (const [file, query] of QUERIES) {
               const o = await on.run(file, query);
               out.set(
                  `${file} ${query}`,
                  "error" in o
                     ? { answer: String(o.error), servedBy: "error" }
                     : {
                          answer: o.answer.rows
                             .map((r) =>
                                JSON.stringify(r, (_, v) =>
                                   typeof v === "bigint" ? String(v) : v,
                                ),
                             )
                             .sort()
                             .join(),
                          servedBy: o.answer.servedBy,
                       },
               );
            }
            return out;
         };
         const live = await read(loader);
         const bound = await read(await loader.bind());
         const servedBy = new Map<string, number>();
         const different: unknown[] = [];
         for (const [query, { answer }] of live) {
            const after = bound.get(query)!;
            servedBy.set(
               after.servedBy,
               (servedBy.get(after.servedBy) ?? 0) + 1,
            );
            if (after.answer !== answer) {
               different.push({ query, live: answer, bound: after });
            }
         }
         expect(different).toEqual([]);
         // Both tables answered some, and live answered some. It refuses every
         // chain of two definitions or more over the call: the compiler keeps no
         // argument that far.
         expect([...servedBy.keys()].sort()).toEqual([
            "error",
            "live",
            "materialized",
            "view",
         ]);
      }, 200_000);
   });
}
