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
import { BadRequestError } from "../errors";
import { writePackageFiles } from "../test_helpers/temp_package";
import { annotationNearMisses } from "./annotation_near_miss";
import { Environment } from "./environment";
import { parsePackageName } from "./identity";
import { indexNoteFindings } from "./index_note";

const codes = (text: string) => indexNoteFindings(text).map((f) => f.code);

describe("an `#(index)` note", () => {
   it("reads cleanly with no keys, or with the keys the indexer reads", () => {
      for (const text of [
         "#(index)",
         '#(index) refresh="full"',
         '#(index) freshness.window="6h" freshness.fallback="live"',
         '#(index) freshness { window="6h" fallback="stale_ok" }',
         '#(index) refresh="a # b"',
      ]) {
         expect([text, codes(text)]).toEqual([text, []]);
      }
   });

   it("fails on `#(index_values)`, in any form, with the rewrite to `#(index)`", () => {
      const [finding, ...rest] = indexNoteFindings("#(index_values) n=200");
      expect(rest).toEqual([]);
      expect(finding).toMatchObject({
         code: "index-invalid",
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
         expect([text, codes(text)]).toEqual([text, ["index-invalid"]]);
         expect(indexNoteFindings(text)[0]?.message).toContain(
            "`#(index_values)` is no longer read",
         );
      }
      expect(
         indexNoteFindings('#(index_values) refresh="full"')[0],
      ).toMatchObject({ rewrite: "write `#(index)`" });
   });

   it("fails on `#(index)` spelled any other way", () => {
      for (const text of [
         "#( index )",
         "#(index n=5)",
         "#(index)n=1",
         "# (index) n=1",
         "#[index]",
         "#|(index) |#",
      ]) {
         expect([text, codes(text)]).toEqual([text, ["index-invalid"]]);
         expect(indexNoteFindings(text)[0]?.rewrite).toStartWith(
            "write `#(index)`",
         );
      }
   });

   it("fails on a note sharing its line, which the tag parser reads as a comment", () => {
      const [doc] = indexNoteFindings('#(index) #(doc) "The carrier"');
      expect(doc).toMatchObject({
         code: "index-invalid",
         message:
            '`#(index) #(doc) "The carrier"`: `#(doc) "The carrier"` shares the line, where the tag parser reads it as a comment, so it is not read',
         rewrite: "move `#(doc)` to its own line",
      });
      expect(indexNoteFindings('#(index) #" The carrier')[0]?.rewrite).toBe(
         "move `#(doc)` to its own line",
      );
      expect(indexNoteFindings("#(index) # bar_chart")[0]?.rewrite).toBe(
         "move `# bar_chart` to its own line",
      );
      // What precedes the comment is still checked.
      expect(codes("#(index) n=1 #(doc) x")).toEqual([
         "index-invalid",
         "index-unknown-key",
      ]);
   });

   it("fails on a bare word, naming the primary-key fix for `primary_key`", () => {
      for (const word of ["primary_key", "primary"]) {
         const [finding, ...rest] = indexNoteFindings(`#(index) ${word}`);
         expect(rest).toEqual([]);
         expect(finding).toMatchObject({
            code: "index-invalid",
            message: `\`#(index) ${word}\`: \`${word}\` is a bare word #(index) does not read`,
            rewrite:
               "remove it; a primary key is declared with `primary_key:` on the source",
         });
      }
      expect(indexNoteFindings("#(index) searchable")[0]).toMatchObject({
         code: "index-invalid",
         rewrite:
            "remove it: #(index) reads only refresh=, freshness.window= and freshness.fallback=",
      });
      expect(codes("#(index) a, b")).toEqual([
         "index-invalid",
         "index-invalid",
      ]);
      expect(indexNoteFindings("#(index) refresh")[0]?.message).toContain(
         "`refresh` has no value",
      );
      expect(codes("#(index) freshness")).toEqual(["index-invalid"]);
   });

   it("fails on a value list", () => {
      for (const text of ['#(index) ["a", "b"]', '#(index) "a"']) {
         expect([text, codes(text)]).toEqual([text, ["index-invalid"]]);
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
         ["index-invalid", "s.a"],
         ["index-invalid", "s.b"],
      ]);
   });

   it("adds the placement finding for an index note off a dimension", () => {
      const findings = annotationNearMisses([
         { text: "#(index)", placement: "measure", subject: "s.m" },
         { text: "#(index)", placement: "view", subject: "s.v" },
         { text: "#(index)", placement: "join", subject: "s.j" },
      ]);
      expect(findings.map((f) => [f.code, f.subject])).toEqual([
         ["index-invalid", "s.m"],
         ["index-invalid", "s.v"],
         ["index-invalid", "s.j"],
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
  #(index) refresh="full"
  dimension: cat is category
}
`),
         ).toBeUndefined();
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
}
`);
         expect(error).toBeInstanceOf(BadRequestError);
         const message = (error as Error).message;
         expect(message).toContain(
            "model.malloy: `#(index_values) n=200`: `#(index_values)` is no longer read (line 3); write `#(index)` without n=, which it does not read. [index-invalid]",
         );
         expect(message).toContain("(line 5); move `#(doc)` to its own line");
         expect(message).toContain(
            "(line 7); remove it; a primary key is declared with `primary_key:` on the source",
         );
         expect(message).toContain(
            "model.malloy: `#(index)` is misplaced: it is on a measure",
         );
         expect(message).toContain("(line 9)");
      },
      { timeout: 30000 },
   );
});
