// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   TEST_NEAR_MISS_CODE,
   TEST_UNKNOWN_KEY_CODE,
   TEST_UNPARSEABLE_CODE,
} from "../../core/annotations/test_keys";
import {
   notesInText,
   testFileParseFindings,
   testFiles,
   testNoteParseFindings,
} from "./test_file_check";
import { testFileURL } from "../../../test_helpers/test_file_url";

const EXAMPLE = path.resolve(
   import.meta.dir,
   "../../../../../../examples/tested-shop",
);

const temps: string[] = [];
afterAll(() => {
   for (const dir of temps) fs.rmSync(dir, { recursive: true, force: true });
});

const codes = (text: string) =>
   testNoteParseFindings(text, "x.test.malloy").map((f) => [f.line, f.code]);

describe("plain check mode's parse of test files", () => {
   it("reads a line note and a block note, each where it starts", () => {
      const notes = notesInText(
         '// c\n  #(test) unique\n#|(test) run_as="caller"\n  expect.empty\n|#\n## model\nquery: q is x -> y\n',
         testFileURL("x.test.malloy"),
      );
      expect(notes.map((n) => [n.at.range.start.line, n.text])).toEqual([
         [1, "#(test) unique"],
         [2, '#|(test) run_as="caller"\n  expect.empty'],
      ]);
      expect(notes[0].at.range.start.character).toBe(2);
   });

   it("reports a note that does not parse, an unknown key and a near miss, each at its line", () => {
      expect(
         codes(
            [
               "#(test) expect.rows=[{ a=1 }",
               "#(test) expect.rowz=[]",
               "#(tests) expect.empty",
               "#(test) expect.empty",
            ].join("\n"),
         ),
      ).toEqual([
         [3, TEST_NEAR_MISS_CODE],
         [1, TEST_UNPARSEABLE_CODE],
         [2, TEST_UNKNOWN_KEY_CODE],
      ]);
   });

   it("leaves what needs the compiled model to the test run: a key at the wrong placement, a value's type", () => {
      // `unique` is a field's or a source's, and `severity` takes a word: the
      // placement and the value are judged only where the note sits.
      expect(codes("#(test) unique severity=5\nquery: q is x -> y")).toEqual(
         [],
      );
   });

   it("names the file and the rewrite", () => {
      const [f] = testNoteParseFindings(
         "#(test) expect.rowz=[]",
         "orders.test.malloy",
      );
      expect(f.file).toBe("orders.test.malloy");
      expect(f.column).toBe(1);
      expect(f.message).toContain("did you mean `expect.rows=`?");
   });

   it("finds nothing wrong in the tested-shop example's test files", () => {
      expect(testFiles(EXAMPLE)).toEqual(["orders.test.malloy"]);
      expect(testFileParseFindings(EXAMPLE)).toEqual([]);
   });

   it("reads *.test.malloy anywhere and every model under tests/, never fixtures or expectations", () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "test-file-check-"));
      temps.push(dir);
      for (const rel of [
         "model.malloy",
         "sub/a.test.malloy",
         "tests/b.malloy",
         "tests/fixtures/set/c.malloy",
         "tests/expected/d.malloy",
      ]) {
         fs.mkdirSync(path.dirname(path.join(dir, rel)), { recursive: true });
         fs.writeFileSync(path.join(dir, rel), "#(tests) unique\n");
      }
      expect(testFiles(dir)).toEqual(["sub/a.test.malloy", "tests/b.malloy"]);
      expect(testFileParseFindings(dir).map((f) => f.file)).toEqual([
         "sub/a.test.malloy",
         "tests/b.malloy",
      ]);
   });
});
