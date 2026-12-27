// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The load reads a model's `##` notes from `Model.modelAnnotations` where a
 * compiled `Model` is in hand, and from Publisher's fold of the `ModelDef`
 * (`modelNoteTexts`) where only the IR is. The two must read the same notes,
 * in the same order, for every model shape the load sees.
 */

import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
   type Model,
} from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { modelNoteTexts } from "./annotations";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

const table = `duckdb.sql("select 1 as n")`;

const runtime = new Runtime({
   urlReader: new InMemoryURLReader(
      new Map([
         [testFileURL("plain.malloy"), `## plain\nsource: p is ${table}\n`],
         [testFileURL("bare.malloy"), `source: b is ${table}\n`],
         [
            testFileURL("base.malloy"),
            `##(authorize) org = 1\n## base=1\nsource: s is ${table}\n`,
         ],
         [
            testFileURL("importer.malloy"),
            `## artifact layout=grid\nimport "base.malloy"\nsource: t is s\n`,
         ],
         [
            testFileURL("silent_importer.malloy"),
            `import "base.malloy"\nsource: t is s\n`,
         ],
         [
            testFileURL("chain.malloy"),
            `## top\nimport "importer.malloy"\nsource: u is t\n`,
         ],
      ]),
   ),
   connections: new FixedConnectionMap(new Map([["duckdb", conn]]), "duckdb"),
});

const load = (file: string): Promise<Model> =>
   runtime.loadModel(new URL(testFileURL(file))).getModel();

/** What `Model.modelAnnotations` reads beside Publisher's fold of the IR. */
const both = (model: Model) => ({
   malloy: model.modelAnnotations.texts(),
   publisher: modelNoteTexts(model._modelDef),
});

describe("modelNoteTexts against Model.modelAnnotations", () => {
   it("agree on a model with no `##` of its own", async () => {
      const { malloy, publisher } = both(await load("bare.malloy"));
      expect(malloy).toEqual([]);
      expect(publisher).toEqual(malloy);
   });

   it("agree on a plain model", async () => {
      const { malloy, publisher } = both(await load("plain.malloy"));
      expect(malloy).toEqual(["## plain\n"]);
      expect(publisher).toEqual(malloy);
   });

   it("agree on an importer with its own `##`, reading every level", async () => {
      const { malloy, publisher } = both(await load("importer.malloy"));
      // The imported level first, as every reader of `texts()` sees it.
      expect(malloy).toEqual([
         "##(authorize) org = 1\n",
         "## base=1\n",
         "## artifact layout=grid\n",
      ]);
      expect(publisher).toEqual(malloy);
   });

   it("agree on an importer with no `##` of its own", async () => {
      const { malloy, publisher } = both(await load("silent_importer.malloy"));
      expect(malloy).toEqual(["##(authorize) org = 1\n", "## base=1\n"]);
      expect(publisher).toEqual(malloy);
   });

   it("agree on a chain of imports", async () => {
      const { malloy, publisher } = both(await load("chain.malloy"));
      expect(malloy).toEqual([
         "##(authorize) org = 1\n",
         "## base=1\n",
         "## artifact layout=grid\n",
         "## top\n",
      ]);
      expect(publisher).toEqual(malloy);
   });

   it("agree on a notebook's cells compiled over a model", async () => {
      const cell = await runtime
         .loadModel(new URL(testFileURL("importer.malloy")))
         .extendModel(`## cell=1\nsource: v is t\n`)
         .extendModel(`## cell=2\nsource: w is v\n`)
         .getModel();
      const { malloy, publisher } = both(cell);
      expect(malloy).toContain("## cell=1\n");
      expect(malloy).toContain("## cell=2\n");
      expect(malloy).toContain("##(authorize) org = 1\n");
      expect(publisher).toEqual(malloy);
   });
});
