// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored source with a parameter default, and a stored view on it, read
 * through chains of up to four definitions of every kind
 * (argument_chains.ts), each with no argument, the default and another one
 * (#3195). With the tables bound, each query's rows, or its error, are live's.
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
  SELECT * FROM (VALUES (1, 'A', 0), (2, 'A', 0), (3, 'B', 0), (4, 'C', 0)) AS t(id, category, spare)
""")`,
   "a table": "duckdb.table('rows.csv')",
};
/** Each part of the queries is a case of its own: all of them take minutes on Windows. */
const PARTS = [1, 2, 3, 4, 5, 6];
const ROWS = { "rows.csv": "id,category,spare\n1,A,0\n2,A,0\n3,B,0\n4,C,0\n" };

for (const [over, raw] of Object.entries(RAW)) {
   const { chains, files } = argumentChains(raw, 12);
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

      type Answers = Map<string, { answer: string; servedBy: string }>;
      const read = async (on: Pick<typeof loader, "run">, part: number) => {
         const out: Answers = new Map();
         for (const [i, [file, query]] of QUERIES.entries()) {
            if ((i % PARTS.length) + 1 !== part) continue;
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

      // Read before the bind below, so these cases run first, in order.
      const live = new Map<number, Answers>();
      it.each(PARTS)(
         "reads part %d of the queries live",
         async (part) => {
            live.set(part, await read(loader, part));
         },
         100_000,
      );

      describe("with the tables bound", () => {
         let bound: Awaited<ReturnType<typeof loader.bind>>;
         const servedBy = new Set<string>();
         let compared = 0;

         beforeAll(async () => {
            bound = await loader.bind();
         }, 100_000);

         it.each(PARTS)(
            "answers each query of part %d, or refuses it, as live does",
            async (part) => {
               const before = live.get(part)!;
               const different: unknown[] = [];
               for (const [query, after] of await read(bound, part)) {
                  compared++;
                  servedBy.add(after.servedBy);
                  const { answer } = before.get(query)!;
                  if (after.answer !== answer) {
                     different.push({ query, live: answer, bound: after });
                  }
               }
               expect(different).toEqual([]);
            },
            100_000,
         );

         // Both tables answered some, and live answered some. It refuses every
         // chain of two definitions or more over the call that declares no
         // parameter of the name: the compiler keeps no argument that far.
         it("reads both tables, and live, across all the queries", () => {
            expect(compared).toBe(QUERIES.length);
            expect([...servedBy].sort()).toEqual([
               "error",
               "live",
               "materialized",
               "view",
            ]);
         });
      });
   });
}
