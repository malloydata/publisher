// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * N11: a location's columns count a character outside Unicode's basic plane
 * (an emoji) as one where a JavaScript string counts two: its `start` by those
 * before it on its line, its `end` by all those before it in the file, and an
 * `end` that this puts ahead of the object's own line is the end of the file.
 *
 * Malloy issue: none filed yet.
 * When this fails (a location's columns are a string's), delete the
 * conversions in `service/core/text_span.ts`: its readers then need only the
 * line's start plus the column.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { testFileURL } from "../test_helpers/test_file_url";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

const BASE = 'source: base_t is duckdb.sql("select 1 as id")\n';

/** Where Malloy says `two` is, declared by the last line of `text`. */
async function rangeOfTwo(text: string) {
   const model = await new Runtime({
      connection: conn,
      urlReader: { readURL: async () => text },
   })
      .loadModel(new URL(testFileURL("pkg", "m.malloy")))
      .getModel();
   return (model._modelDef.contents.two as { location?: { range: unknown } })
      .location?.range;
}

describe("N11: a location after an emoji", () => {
   it("is a string's columns with none, or with an accented letter", async () => {
      expect(await rangeOfTwo(`// é\n${BASE}source: two is base_t\n`)).toEqual({
         start: { line: 2, character: 8 },
         end: { line: 2, character: 21 },
      });
   });

   it("ends one short for each emoji before it in the file", async () => {
      expect(
         await rangeOfTwo(
            `// \u{1F4C8}\u{1F4C8}\n${BASE}source: two is base_t\n`,
         ),
      ).toEqual({
         start: { line: 2, character: 8 },
         end: { line: 2, character: 19 },
      });
   });

   it("starts one short for each emoji before it on its line", async () => {
      expect(
         await rangeOfTwo(`${BASE}/* \u{1F4C8} */ source: two is base_t\n`),
      ).toEqual({
         start: { line: 1, character: 16 },
         end: { line: 1, character: 29 },
      });
   });

   it("ends at the end of the file when its end falls before its line", async () => {
      expect(
         await rangeOfTwo(
            `// ${"\u{1F4C8}".repeat(30)}\n${BASE}source: two is base_t\n// last\n`,
         ),
      ).toEqual({
         start: { line: 2, character: 8 },
         end: { line: 3, character: 7 },
      });
   });
});
