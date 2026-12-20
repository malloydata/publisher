// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The index rule: only `#(index)` is read, with the keys the hosted indexer
 * reads, and every other spelling, key, bare word or note sharing its line
 * fails the load, naming the file, the line, the text and the fix.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import { BadRequestError } from "../../../errors";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import { annotationNearMisses } from "../../model/annotation_near_miss";
import { Environment } from "../../environment/environment";
import { parsePackageName } from "../identity";
import { isIndexFamilyNote } from "./annotation_reader";
import { indexNoteFindings } from "./index_note";

const codes = (text: string) => indexNoteFindings(text).map((f) => f.code);

describe("an `#(index)` note", () => {
   it("reads cleanly with no keys, or with the keys the indexer reads", () => {
      for (const text of [
         "#(index)",
         '#(index) refresh="full"',
         '#(index) refresh="incremental"',
         '#(index) freshness.window="6h" freshness.fallback="live"',
         '#(index) freshness { window="6h" fallback="refuse" }',
         '#(index) freshness.window="90s"',
         '#(index) freshness.window="2w"',
      ]) {
         expect([text, codes(text)]).toEqual([text, []]);
      }
   });

   it("fails on `#(index_values)`, in any form, with the rewrite to `#(index)`", () => {
      const [finding, ...rest] = indexNoteFindings("#(index_values) n=200");
      expect(rest).toEqual([]);
      expect(finding).toMatchObject({
         code: "index-values-retired",
         outcome: "malformed",
         message:
            "`#(index_values) n=200`: `#(index_values)` is no longer read",
         rewrite: "write `#(index)` without n=, which it does not read",
      });
      for (const text of [
         "#(index_values)",
         "#( index_values n=200 )",
         "#(index_values)n=200",
      ]) {
         expect([text, codes(text)]).toEqual([text, ["index-values-retired"]]);
         expect(indexNoteFindings(text)[0]?.message).toContain(
            "`#(index_values)` is no longer read",
         );
      }
      expect(
         indexNoteFindings('#(index_values) refresh="full"')[0],
      ).toMatchObject({ rewrite: "write `#(index)`" });
   });

   it("fails on `#(index)` spelled any other way, giving the reason", () => {
      const cases: Array<[string, string, string]> = [
         [
            "#( index )",
            "a space inside or before the parentheses hides it from the index",
            "write `#(index)`, with no spaces",
         ],
         [
            "# (index) n=1",
            "a space inside or before the parentheses hides it from the index",
            "write `#(index)`, with no spaces",
         ],
         [
            "#(index n=5)",
            "its keys are inside the parentheses, where they are not read",
            "write `#(index)` with its keys after it",
         ],
         [
            "#(index)n=1",
            "nothing glued to `#(index)` is read",
            "put a space after `#(index)`",
         ],
         [
            "#[index]",
            "the index reads only `#(index)`, with parentheses, as a line note",
            "write `#(index)`",
         ],
         [
            "#|(index) |#",
            "the index reads only `#(index)`, with parentheses, as a line note",
            "write `#(index)`",
         ],
      ];
      for (const [text, why, fix] of cases) {
         expect([text, indexNoteFindings(text)]).toEqual([
            text,
            [
               {
                  route: "index",
                  outcome: "malformed",
                  code: "index-near-miss",
                  message: `\`${text}\`: ${why}`,
                  rewrite: fix,
               },
            ],
         ]);
      }
   });

   it("fails on a near miss of `#(index)` or `#(index_values)`", () => {
      for (const text of [
         "#(Index)",
         '#(INDEX) refresh="full"',
         "#(indexed)",
         "#(indexes)",
         "#(indices)",
         "#(idnex)",
         "#(indx)",
         "#(index_value) n=5",
         "#(index-values)",
         "#(Index_Values)",
         "#( indexed )",
         "# (indexed)",
      ]) {
         expect([text, isIndexFamilyNote(text), codes(text)]).toEqual([
            text,
            true,
            ["index-near-miss"],
         ]);
         expect(indexNoteFindings(text)[0]?.rewrite).toBe("write `#(index)`");
      }
      expect(indexNoteFindings("#(indexed)")[0]?.message).toBe(
         "`#(indexed)`: `indexed` is not read as `#(index)`",
      );
   });

   it("leaves routes that are not near misses of the index alone", () => {
      for (const text of [
         "#(include)",
         "#(inline)",
         "#(indent)",
         "#(inbox)",
         "#(indexer)",
         "#(int)",
         "#(doc) index",
         "# index",
         "# indexed",
         "##(Index)",
      ]) {
         expect([text, isIndexFamilyNote(text)]).toEqual([text, false]);
      }
   });

   it("fails on text after `#(index)`, which is never read", () => {
      const [doc] = indexNoteFindings('#(index) #(doc) "The carrier"');
      expect(doc).toMatchObject({
         code: "index-bad-value",
         message:
            '`#(index) #(doc) "The carrier"`: `#(doc) "The carrier"` shares the line, where it is not read',
         rewrite: "move `#(doc)` to its own line",
      });
      expect(indexNoteFindings('#(index) #" The carrier')[0]?.rewrite).toBe(
         "move `#(doc)` to its own line",
      );
      const comment =
         "remove the text after `#(index)`; write a comment as `// …` on the line above";
      for (const text of [
         "#(index) # the category the order is in",
         "#(index) -- note",
         "#(index) // note",
         '#(index) refresh="full" -- note',
      ]) {
         expect([text, indexNoteFindings(text)]).toEqual([
            text,
            [
               expect.objectContaining({
                  code: "index-bad-value",
                  rewrite: comment,
               }),
            ],
         ]);
      }
      expect(indexNoteFindings("#(index) -- note")[0]?.message).not.toContain(
         "value list",
      );
      // A quoted value may hold the characters: only the value is refused.
      const [quotedValue, ...others] = indexNoteFindings(
         '#(index) refresh="a -- b // c # d"',
      );
      expect(others).toEqual([]);
      expect(quotedValue?.message).toContain(
         "has a refresh= that is not one of",
      );
      // What precedes the trailing text is still checked.
      expect(codes("#(index) n=1 #(doc) x")).toEqual([
         "index-bad-value",
         "index-unknown-key",
      ]);
   });

   it("fails on a bare word, naming the primary-key fix for `primary_key`", () => {
      for (const word of ["primary_key", "primary"]) {
         const [finding, ...rest] = indexNoteFindings(`#(index) ${word}`);
         expect(rest).toEqual([]);
         expect(finding).toMatchObject({
            code: "index-bad-value",
            message: `\`#(index) ${word}\`: \`${word}\` is a bare word #(index) does not read`,
            rewrite:
               "remove it; a primary key is declared with `primary_key:` on the source",
         });
      }
      expect(indexNoteFindings("#(index) searchable")[0]).toMatchObject({
         code: "index-bad-value",
         rewrite:
            "remove it: #(index) reads only refresh=, freshness.window= and freshness.fallback=",
      });
      expect(codes("#(index) a, b")).toEqual([
         "index-bad-value",
         "index-bad-value",
      ]);
      expect(indexNoteFindings("#(index) refresh")[0]?.message).toContain(
         "`refresh` has no value",
      );
      expect(codes("#(index) freshness")).toEqual(["index-bad-value"]);
   });

   it("fails on a value list", () => {
      for (const text of ['#(index) ["a", "b"]', '#(index) "a"']) {
         expect([text, codes(text)]).toEqual([text, ["index-bad-value"]]);
         expect(indexNoteFindings(text)[0]?.message).toContain(
            "takes keys, not a value list",
         );
      }
   });

   it("fails on a payload that does not parse", () => {
      expect(codes("#(index) values=[a, b")).toEqual(["index-unparseable"]);
   });

   it("fails on an unknown key, suggesting the nearest", () => {
      expect(indexNoteFindings("#(index) n=200")[0]).toMatchObject({
         code: "index-unknown-key",
         message:
            "`#(index) n=200`: `n=` is not a key #(index) reads, so it does nothing",
      });
      expect(indexNoteFindings('#(index) refrsh="full"')[0]?.message).toContain(
         "(did you mean `refresh=`?)",
      );
      expect(
         indexNoteFindings('#(index) freshness.windw="6h"')[0]?.message,
      ).toContain("`freshness.windw=` is not a key");
      expect(codes('#(index) freshness.max="6h"')).toEqual([
         "index-unknown-key",
      ]);
      expect(indexNoteFindings('#(index) window="6h"')[0]?.message).toContain(
         "(did you mean `freshness.window=`?)",
      );
      expect(
         indexNoteFindings('#(index) fallback="live"')[0]?.message,
      ).toContain("(did you mean `freshness.fallback=`?)");
   });

   it("fails on a value its key does not take, with the freshness grammar's message", () => {
      expect(
         indexNoteFindings('#(index) freshness.fallback="fail"')[0],
      ).toMatchObject({
         code: "index-bad-value",
         outcome: "malformed",
         message:
            '`#(index) freshness.fallback="fail"`: `freshness.fallback="fail"` is no longer supported',
         rewrite: 'remove it, or use "live" or "refuse"',
      });
      expect(
         indexNoteFindings('#(index) freshness.fallback="bogus"')[0],
      ).toMatchObject({
         code: "index-bad-value",
         message:
            '`#(index) freshness.fallback="bogus"`: #(index) has a freshness.fallback= that is not one of live, refuse',
         rewrite: 'use "live" or "refuse"',
      });
      expect(
         indexNoteFindings('#(index) freshness.window="24H"')[0],
      ).toMatchObject({
         code: "index-bad-value",
         message:
            '`#(index) freshness.window="24H"`: #(index) has a freshness.window= that is not a positive duration',
         rewrite:
            'write a whole number greater than zero and one unit (s, m, h, d or w), such as freshness.window="24h"',
      });
      expect(indexNoteFindings('#(index) refresh="nightly"')[0]).toMatchObject({
         code: "index-bad-value",
         message:
            '`#(index) refresh="nightly"`: #(index) has a refresh= that is not one of full, incremental',
         rewrite: 'use "full" or "incremental"',
      });
      for (const text of [
         '#(index) freshness.window="0h"',
         '#(index) freshness.window="1.5h"',
         '#(index) freshness.window="24 hours"',
         "#(index) freshness.window=24",
         '#(index) freshness { window="6h" fallback="fail" }',
         '#(index) refresh="Full"',
         "#(index) refresh=1",
      ]) {
         expect([text, codes(text)]).toEqual([text, ["index-bad-value"]]);
      }
      expect(
         codes(
            '#(index) refresh="never" freshness.window="x" freshness.fallback="fail"',
         ),
      ).toEqual(["index-bad-value", "index-bad-value", "index-bad-value"]);
   });

   it("fails on a property nested under a key, which takes none", () => {
      expect(indexNoteFindings('#(index) refresh="full" { x=1 }')).toEqual([
         expect.objectContaining({
            code: "index-unknown-key",
            message:
               '`#(index) refresh="full" { x=1 }`: `refresh.x=` is not a key #(index) reads, so it does nothing',
            rewrite:
               "remove it: #(index) reads only refresh=, freshness.window= and freshness.fallback=",
         }),
      ]);
      for (const text of [
         '#(index) freshness.window="24h" { unit="h" }',
         '#(index) freshness { window="6h" fallback="live" { why="x" } }',
         '#(index) refresh="full" { x }',
      ]) {
         expect([text, codes(text)]).toEqual([text, ["index-unknown-key"]]);
      }
      expect(codes('#(index) refresh="nightly" { a=1 b=2 }')).toEqual([
         "index-bad-value",
         "index-unknown-key",
         "index-unknown-key",
      ]);
   });

   it("fails on a value written on the `freshness` group, which holds only keys", () => {
      expect(indexNoteFindings('#(index) freshness="24h"')).toEqual([
         expect.objectContaining({
            code: "index-bad-value",
            message:
               '`#(index) freshness="24h"`: `freshness=` has a value of its own, which #(index) does not read',
            rewrite: "write `freshness.window=…` or `freshness.fallback=…`",
         }),
      ]);
      expect(codes('#(index) freshness="24h" { window="6h" }')).toEqual([
         "index-bad-value",
      ]);
      expect(
         codes('#(index) freshness="24h" { window="bad" fallback="live" }'),
      ).toEqual(["index-bad-value", "index-bad-value"]);
   });

   it("reads the last of a repeated key", () => {
      expect(
         codes('#(index) freshness.window="24h" freshness.window="bad"'),
      ).toEqual(["index-bad-value"]);
      expect(
         codes('#(index) freshness.window="bad" freshness.window="24h"'),
      ).toEqual([]);
   });

   it("fails on a retired key, with its rewrite", () => {
      expect(indexNoteFindings("#(index) sharing=private")[0]).toMatchObject({
         code: "index-retired-key",
         rewrite: "set materialization.scope in publisher.json",
      });
      expect(codes('#(index) schedule="0 * * * *"')).toEqual([
         "index-retired-key",
      ]);
   });
});

describe("the index rule in the annotation scan", () => {
   it("checks every index note on a field, and leaves a view's outputs alone", () => {
      const findings = annotationNearMisses([
         {
            text: "#(index) primary_key",
            placement: "dimension",
            subject: "s.a",
         },
         {
            text: "#(index_values) n=5",
            placement: "dimension",
            subject: "s.b",
         },
         { text: "#(index) n=5", subject: "q.c", output: true },
      ]);
      expect(findings.map((f) => [f.code, f.subject])).toEqual([
         ["index-bad-value", "s.a"],
         ["index-values-retired", "s.b"],
      ]);
   });

   it("adds the placement finding for an index note off a dimension", () => {
      const findings = annotationNearMisses([
         { text: "#(index)", placement: "measure", subject: "s.m" },
         { text: "#(index)", placement: "view", subject: "s.v" },
         { text: "#(index)", placement: "join", subject: "s.j" },
      ]);
      expect(findings.map((f) => [f.code, f.subject])).toEqual([
         ["index-misplaced", "s.m"],
         ["index-misplaced", "s.v"],
         ["index-misplaced", "s.j"],
      ]);
      expect(findings[0]?.message).toContain(
         "is misplaced: it is on a measure",
      );
   });
});

describe("the index rule on a loaded package", () => {
   let rootDir: string;
   let envPath: string;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-index-"));
      envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   async function loadError(model: string): Promise<unknown> {
      writePackageFiles(
         path.join(envPath, "pkg"),
         { "model.malloy": model },
         { manifest: { name: "pkg", description: "fixture" } },
      );
      const env = await Environment.create("testEnv", envPath, []);
      try {
         await env.addPackage("pkg");
         await env.getPackage(parsePackageName("pkg"), false);
      } catch (error) {
         return error;
      }
      return undefined;
   }

   const RAW = `source: raw is duckdb.sql("""SELECT 'A' AS category, 1 AS amount""")\n`;

   it(
      "loads a package whose `#(index)` notes read cleanly",
      async () => {
         expect(
            await loadError(`${RAW}source: orders is raw extend {
  #(index)
  dimension: cat is category
  #(index) freshness.window="24h"
  dimension: cat2 is category
  #(index) freshness { window="7d" }
  dimension: cat3 is category
}
`),
         ).toBeUndefined();
      },
      { timeout: 30000 },
   );

   it(
      "reads `refresh` and `freshness.fallback` cleanly, and fails the load on them as the freshness checks",
      async () => {
         const error = await loadError(`${RAW}source: orders is raw extend {
  #(index) refresh="full"
  dimension: cat is category
  #(index) refresh="incremental" freshness.window="24h" freshness.fallback="refuse"
  dimension: cat2 is category
  #(index) freshness { window="7d" fallback="live" }
  dimension: cat3 is category
}
`);
         const message = (error as Error).message;
         expect(message).toContain("[annotation-retired-key]");
         expect(message).toContain("[freshness-fallback-not-allowed]");
         expect(message).not.toContain("[index-bad-value]");
      },
      { timeout: 30000 },
   );

   it(
      "fails the load, naming the file, the line, the text and the fix",
      async () => {
         const error = await loadError(`${RAW}source: orders is raw extend {
  #(index_values) n=200
  dimension: cat is category
  #(index) #(doc) "The amount"
  dimension: amt is amount
  #(index) primary_key
  dimension: cat2 is category
  #(index)
  measure: total is amount.sum()
  #(index) freshness.fallback="fail"
  dimension: cat3 is category
  #(index) refresh="nightly" freshness.window="24H"
  dimension: cat4 is category
}
`);
         expect(error).toBeInstanceOf(BadRequestError);
         const message = (error as Error).message;
         expect(message).toContain(
            "model.malloy line 3: `#(index_values) n=200`: `#(index_values)` is no longer read; write `#(index)` without n=, which it does not read. [index-values-retired]",
         );
         expect(message).toContain(
            'model.malloy line 5: `#(index) #(doc) "The amount"`',
         );
         expect(message).toContain("; move `#(doc)` to its own line");
         expect(message).toContain(
            "model.malloy line 7: `#(index) primary_key`: `primary_key` is a bare word #(index) does not read; remove it; a primary key is declared with `primary_key:` on the source",
         );
         expect(message).toContain(
            "model.malloy line 9: `#(index)` is misplaced: it is on a measure",
         );
         expect(message).toContain(
            'model.malloy line 11: `#(index) freshness.fallback="fail"`: `freshness.fallback="fail"` is no longer supported; remove it, or use "live" or "refuse". [index-bad-value]',
         );
         expect(message).toContain(
            'model.malloy line 13: `#(index) refresh="nightly" freshness.window="24H"`: #(index) has a refresh= that is not one of full, incremental; use "full" or "incremental". [index-bad-value]',
         );
         expect(message).toContain(
            'model.malloy line 13: `#(index) refresh="nightly" freshness.window="24H"`: #(index) has a freshness.window= that is not a positive duration; write a whole number',
         );
      },
      { timeout: 30000 },
   );
});

describe("the index rule at compile_model's append scope", () => {
   let rootDir: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-index-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, {
            "model.malloy": `source: raw is duckdb.sql("""SELECT 'A' AS category, 1 AS amount""") extend {
  dimension: cat is category
}
`,
         }),
      );
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   const append = (source: string) =>
      env.compileSource(
         "pkg",
         "model.malloy",
         source,
         false,
         undefined,
         "append",
      );

   it("reports the appended text's index notes as errors", async () => {
      const { problems } = await append(`source: more is raw extend {
  #(index_values) n=5
  dimension: c2 is category
  #(index)
  measure: total is amount.sum()
}
`);
      expect(
         problems
            .filter((p) => p.code?.startsWith("index-"))
            .map((p) => [p.code, p.severity]),
      ).toEqual([
         ["index-values-retired", "error"],
         ["index-misplaced", "error"],
      ]);
      expect(problems.map((p) => p.message).join("\n")).toContain(
         "`#(index_values)` is no longer read",
      );
   });

   it("never reports the saved model's own index notes, only the appended text's", async () => {
      // A saved file with bad index notes, as an editor holds it before a
      // reload: the load reports them, not an append against the file.
      const pkg = await env.getPackage(parsePackageName("pkg"), false);
      await fs.writeFile(
         path.join(pkg.getPackagePath(), "model.malloy"),
         `source: raw is duckdb.sql("""SELECT 'A' AS category, 1 AS amount""") extend {
  #(index_values) n=5
  dimension: cat is category
  #(idnex)
  dimension: cat2 is category
}
`,
      );
      const indexCodes = (
         problems: Array<{ code?: string; message: string }>,
      ) => problems.filter((p) => p.code?.startsWith("index-"));
      const clean = await append(`source: more is raw extend {
  #(index) refresh="full"
  dimension: c2 is category
}
`);
      expect(indexCodes(clean.problems)).toEqual([]);
      const bad = await append(`source: more is raw extend {
  #(idnex)
  dimension: c2 is category
}
`);
      expect(indexCodes(bad.problems).map((p) => p.message)).toEqual([
         "`#(idnex)`: `idnex` is not read as `#(index)`; write `#(index)`",
      ]);
   });

   it("leaves a clean `#(index)` alone", async () => {
      const { problems } = await append(`source: more is raw extend {
  #(index) refresh="full"
  dimension: c2 is category
}
`);
      expect(problems.filter((p) => p.code?.startsWith("index-"))).toEqual([]);
   });
});
