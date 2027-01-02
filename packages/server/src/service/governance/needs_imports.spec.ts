// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { modelDefOfModel } from "../model/ir/compiled_model";
import { needsImports } from "./needs_imports";

const duckdb = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => duckdb.close());

async function compiled(text: string) {
   const runtime = new SingleConnectionRuntime({ connection: duckdb });
   return modelDefOfModel(await runtime.loadModel(text).getModel());
}

const ONE = `duckdb.sql("select 1 as x")`;

describe("needsImports", () => {
   it.each([
      ["a plain source", `source: s is ${ONE}`],
      ["a description", `#(doc) Not a rule.\nsource: s is ${ONE}`],
      [
         "the filters of a measure, a view and a query",
         `source: s is ${ONE} extend {
            measure: n is count() { where: x > 0 }
            view: v is { where: x = 1; group_by: x; aggregate: n; having: n > 0 }
         }
         query: q is s -> { where: x = 1; select: x }`,
      ],
   ])("says no for %s", async (_what, text) => {
      expect(needsImports(await compiled(text))).toBe(false);
   });

   it.each([
      ["a source's filter", `source: s is ${ONE} extend { where: x = 1 }`],
      [
         "the filter of a joined source",
         `source: s is ${ONE} extend { join_one: j is ${ONE} extend { where: x = 1 } on j.x = x }`,
      ],
      [
         "the filter of a source that only a view joins",
         `source: s is ${ONE} extend { view: v is {
            extend: { join_one: j is ${ONE} extend { where: x = 1 } on j.x = x }
            group_by: j.x
         } }`,
      ],
      [
         "the filter of a source that only a query reads",
         `query: q is ${ONE} extend { where: x = 1 } -> { select: x }`,
      ],
      ["a gate", `#(authorize) false\nsource: s is ${ONE}`],
      ["a row filter", `#(access_filter) x = 1\nsource: s is ${ONE}`],
      ["a ceiling", `#(carries) ["none"]\nsource: s is ${ONE}`],
      ["a gate misspelled", `#( Authorize ) false\nsource: s is ${ONE}`],
      [
         "a filter that a caller sets",
         `#(filter) dimension=x type=equal\nsource: s is ${ONE}`,
      ],
      ["a rule of the whole file", `##(authorize) false\nsource: s is ${ONE}`],
   ])("says yes for %s", async (_what, text) => {
      expect(needsImports(await compiled(text))).toBe(true);
   });

   it("says yes for a filter in a place that it does not know", () => {
      expect(needsImports({ type: "new", filterList: [{}] })).toBe(true);
      expect(needsImports({ notes: [{}] })).toBe(true);
   });
});
