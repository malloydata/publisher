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

/** Every chain this long or shorter is read, and one in {@link EVERY} longer. */
const WHOLE = 2;
const EVERY = 9;
const DEPTH = 4;

interface Chained {
   name: string;
   /** The parameter it declares, if any. */
   param?: string;
   /** The path from it to the stored source's fields. */
   path: string;
   /** Which file declares it: each import hop starts the next. */
   file: number;
   joined: boolean;
}

const ROOT: Chained = {
   name: "s",
   param: "cat",
   path: "",
   file: 0,
   joined: false,
};

/** The ways to read `of`: plainly, at its default and at another argument. */
const callsOf = (of: Chained): string[] =>
   of.param === undefined
      ? [of.name]
      : [
           of.name,
           `${of.name}(${of.param} is 'A')`,
           `${of.name}(${of.param} is 'B')`,
        ];

const files: string[][] = Array.from({ length: DEPTH + 1 }, () => []);
const imported: Set<string>[] = files.map(() => new Set());
let minted = 0;

/** The definitions one hop over `of`, each written to its file. */
function hopsOver(of: Chained): Chained[] {
   const out: Chained[] = [];
   const add = (text: (name: string) => string, over: Partial<Chained>) => {
      const next = {
         ...of,
         param: undefined,
         ...over,
         name: `c${minted++}`,
      };
      files[next.file].push(text(next.name));
      out.push(next);
   };
   for (const call of callsOf(of)) {
      add(
         (n) => `source: ${n} is ${call} extend { dimension: d_${n} is 1 }`,
         {},
      );
      add((n) => `source: ${n} is ${call}`, {});
      add(
         (n) =>
            `source: ${n} is raw extend { join_one: j is ${call} on j.id = id }`,
         { path: `j.${of.path}`, joined: true },
      );
      add((n) => `source: ${n} is ${call}`, { file: of.file + 1 });
      imported[of.file + 1].add(of.name);
   }
   if (of.param !== undefined) {
      add(
         (n) =>
            `source: ${n}(q::string is 'A') is ${of.name}(${of.param} is q) extend { dimension: d_${n} is 1 }`,
         { param: "q" },
      );
   }
   return out;
}

const chains: Chained[] = [ROOT];
for (let depth = 1, level = [ROOT]; depth <= DEPTH; depth++) {
   level = level
      .filter((_, i) => depth <= WHOLE + 1 || i % EVERY === 0)
      .flatMap(hopsOver);
   chains.push(...level);
}

const HEAD = "##! experimental.parameters\n";
const BASE = `${HEAD}source: raw is duckdb.sql("""
  SELECT * FROM (VALUES (1, 'A'), (2, 'A'), (3, 'B'), (4, 'C')) AS t(id, category)
""")
#(materialize)
source: s(cat::string is 'A') is raw extend {
  where: category = cat
  dimension: is_cat is category = cat
  #(materialize)
  view: v is { group_by: category; aggregate: n is count() }
}
`;

const model = (file: number) => `m${file}.malloy`;
const textOf = (lines: string[], file: number): string =>
   file === 0
      ? BASE + lines.join("\n")
      : `${HEAD}import { raw } from "m0.malloy"
${imported[file].size ? `import { ${[...imported[file]].join(", ")} } from "${model(file - 1)}"` : ""}
${lines.join("\n")}
`;

const QUERIES = chains.flatMap((c) =>
   callsOf(c).flatMap((call) => [
      [
         model(c.file),
         `run: ${call} -> { group_by: id, k is ${c.path}id, x is ${c.path}is_cat }`,
      ],
      [model(c.file), `run: ${call} -> { group_by: k is ${c.path}id }`],
      ...(c.joined ? [] : [[model(c.file), `run: ${call} -> v`]]),
   ]),
);

describe("a stored source and its stored view, read through a chain of definitions", () => {
   let loader: Awaited<ReturnType<typeof loadFixture>>;

   beforeAll(async () => {
      loader = await loadFixture(
         Object.fromEntries(
            files.map((lines, i) => [model(i), textOf(lines, i)]),
         ),
      );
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
                          .map((r) => JSON.stringify(r))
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
         servedBy.set(after.servedBy, (servedBy.get(after.servedBy) ?? 0) + 1);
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
