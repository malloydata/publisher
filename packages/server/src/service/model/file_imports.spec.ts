// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, expect, it } from "bun:test";
import { testFileURL } from "../../test_helpers/test_file_url";
import { MAX_TAG_COPIES, TagCopiesError } from "../core/annotations/tag_copies";
import { FileImports } from "./file_imports";
import { inferredExtendedSource } from "./ir/source_graph";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

const at = (file: string) => testFileURL("my pkg", file);
const source = (name: string) =>
   `source: ${name} is duckdb.sql("select 1 as id")\n`;

function load(texts: Record<string, string>, file: string) {
   const connections = new FixedConnectionMap(
      new Map([["duckdb", conn]]),
      "duckdb",
   );
   return new Runtime({
      urlReader: new InMemoryURLReader(
         new Map(Object.entries(texts).map(([name, text]) => [at(name), text])),
      ),
      connections,
      cacheManager: new FileImports({ connections }),
   })
      .loadModel(new URL(at(file)))
      .getModel();
}

it("gives a source the ID that its own file's compile gives it, at any depth", async () => {
   const texts = {
      "é.malloy": source("deep"),
      "b.malloy": `import "é.malloy"\nsource: mid is deep extend {}\n`,
      "a.malloy": `import "b.malloy"\nimport "é.malloy"\nsource: top is mid extend {}\n`,
   };
   const { contents, sourceRegistry } = (await load(texts, "a.malloy"))
      ._modelDef;
   expect(
      ["deep", "mid", "top"].map(
         (name) => (contents[name] as { sourceID?: string }).sourceID,
      ),
   ).toEqual([
      `deep@${at("é.malloy")}`,
      `mid@${at("b.malloy")}`,
      `top@${at("a.malloy")}`,
   ]);
   expect(Object.keys(sourceRegistry).filter((id) => /[é ]/.test(id))).toEqual(
      [],
   );
});

it("leaves an import that does not compile for its importer to name", async () => {
   const texts = {
      "a.malloy": `import "b c.malloy"\n`,
      "b c.malloy": "source: bad is nowhere\n",
   };
   await expect(load(texts, "a.malloy")).rejects.toThrow(
      "Reference to undefined object 'nowhere'",
   );
});

it("does not hide that an import's tags copy more than a tag may hold", async () => {
   const copies = Array.from(
      { length: MAX_TAG_COPIES + 1 },
      (_, i) => `b${i} := $a`,
   );
   const texts = {
      "a.malloy": `import "b c.malloy"\n`,
      "b c.malloy": `##! a=1 ${copies.join(" ")}\n${source("one")}`,
   };
   await expect(load(texts, "a.malloy")).rejects.toThrow(TagCopiesError);
});

it("ends where files import each other", async () => {
   const texts = {
      "a b.malloy": `import "c d.malloy"\n${source("one")}`,
      "c d.malloy": `import "a b.malloy"\n${source("two")}`,
   };
   const settled = await load(texts, "a b.malloy").then(
      () => "compiled",
      () => "refused",
   );
   expect(["compiled", "refused"]).toContain(settled);
});

it.each([
   "plain.malloy",
   "a b.malloy",
   "é.malloy",
   "a~b.malloy",
   "a[1].malloy",
])("lets an extension find its base in %s", async (file) => {
   await conn.runSQL("create or replace table t as select 1 as id");
   const def = (
      await load(
         {
            [file]: "source: base is duckdb.table('t')\n",
            "top.malloy": `import "${file}"\nsource: top is base extend { dimension: twice is id * 2 }\n`,
         },
         "top.malloy",
      )
   )._modelDef;
   expect(inferredExtendedSource(def.contents.top, def)).toBe(
      def.contents.base,
   );
});
