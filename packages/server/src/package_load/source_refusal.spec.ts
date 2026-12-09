// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { MalloyError, type LogMessage } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import {
   removeListItem,
   removeStatement,
   topLevelStatements,
} from "../service/refusal_text";
import { jobFiles } from "./job_files";
import { compileWithRefusal } from "./source_refusal";
import { testFileURL } from "../test_helpers/test_file_url";

const URL_ = new URL(testFileURL("pkg", "a.malloy"));

function problem(line: number, message: string, code = "source-not-found") {
   return {
      message,
      code,
      severity: "error",
      at: {
         url: URL_.toString(),
         range: {
            start: { line, character: 0 },
            end: { line, character: 1 },
         },
      },
   } as LogMessage;
}

/** Files holding `text` for a.malloy, as a load that already read it. */
async function filesWith(text: string) {
   const files = jobFiles({ readURL: async () => text });
   await files.reader.readURL(URL_);
   return files;
}

describe("the refusal text edits", () => {
   const text = [
      "##! experimental.givens",
      "#(doc) the orders",
      "source: a is duckdb.table('t') extend { dimension: d is x }",
      "source: b is a extend {}, c is a",
      'import { p, q } from "other.malloy"',
      "export { a, b }",
      "",
   ].join("\n");

   it("reads each top-level statement with its annotations and names", () => {
      const statements = topLevelStatements(text)!;
      expect(statements.map((s) => [s.keyword, s.names])).toEqual([
         ["source", ["a"]],
         ["source", ["b", "c"]],
         ["import", []],
         ["export", []],
      ]);
      expect(text.slice(statements[0].from, statements[0].head)).toBe(
         "#(doc) the orders\n",
      );
      expect(statements[2].items?.map((i) => i.name)).toEqual(["p", "q"]);
      expect(statements[2].importPath).toBe("other.malloy");
   });

   it("only blanks: every line and every later position stays", () => {
      const statements = topLevelStatements(text)!;
      const edited = removeStatement(text, statements[0]);
      expect(edited.length).toBe(text.length);
      expect(edited.split("\n").length).toBe(text.split("\n").length);
      // The file's own annotation is never removed.
      expect(edited.startsWith("##! experimental.givens")).toBe(true);
      expect(edited.indexOf("source: b")).toBe(text.indexOf("source: b"));
   });

   it("narrows a list by one name, and never empties it", () => {
      const statements = topLevelStatements(text)!;
      const exported = statements[3];
      const narrowed = removeListItem(text, exported, exported.items![0])!;
      expect(narrowed).toContain("export {    b }");
      const after = topLevelStatements(narrowed)![3];
      expect(removeListItem(narrowed, after, after.items![0])).toBeUndefined();
   });
});

describe("the refusal bound", () => {
   it("refuses the file whole, with the first round's error, once the rounds run out", async () => {
      const text = [
         "source: s0 is duckdb.table('t') extend { dimension: d is nope }",
         "source: s1 is s0 extend {}",
         "source: s2 is s1 extend {}",
         "",
      ].join("\n");
      const files = await filesWith(text);
      let compiles = 0;
      const first = new MalloyError("x", [
         problem(0, "'nope' is not defined", "field-not-found"),
      ]);
      const outcome = await compileWithRefusal({
         url: URL_,
         first,
         files,
         bound: { maxRounds: 2, budgetMs: 30_000 },
         refusedFiles: new Set(),
         compile: async () => {
            compiles++;
            throw new MalloyError("x", [
               problem(
                  compiles,
                  `Reference to undefined object 's${compiles - 1}'`,
               ),
            ]);
         },
      });
      expect(outcome).toMatchObject({
         scope: "model",
         code: "load-refusal-unbounded",
         compilerCode: "field-not-found",
      });
      expect(compiles).toBe(1);
      // A refused file is never served half-edited.
      expect(files.edits.size).toBe(0);
      expect(files.compiledTexts.size).toBe(0);
   });

   it("refuses the file whole when an error lands outside every removable statement", async () => {
      const text = "given: X :: string\nsource: a is duckdb.table('t')\n";
      const files = await filesWith(text);
      const outcome = await compileWithRefusal({
         url: URL_,
         first: new MalloyError("x", [problem(0, "bad given", "x")]),
         files,
         bound: { maxRounds: 16, budgetMs: 30_000 },
         refusedFiles: new Set(),
         compile: async () => "never",
      });
      expect(outcome).toMatchObject({
         scope: "model",
         code: "load-compile-failed",
      });
   });
});
