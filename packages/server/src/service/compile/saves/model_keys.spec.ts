// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import * as path from "path";
import { pathToFileURL } from "url";
import {
   diskReader,
   lacksItsData,
   malloyFilesOf,
   REPOSITORY,
   REPOSITORY_PACKAGES,
} from "../../../test_helpers/repository_packages";
import type { CompileInput } from "../../address/compiled_model_key";
import {
   InputsNotWholeError,
   ModelKeys,
   type CompiledWith,
} from "./model_keys";

const ROOT = pathToFileURL(path.resolve("/package")).href + "/";

const table = (
   name: string,
   columns: string[] = ["id"],
   connection = "wh",
): CompileInput => ({
   kind: "table",
   connection,
   dialect: "postgres",
   name,
   schema: {
      fields: columns.map((column) => ({ name: column, type: "number" })),
   },
});
const sql = (text: string, columns: string[] = ["id"]): CompileInput => ({
   kind: "sql",
   connection: "wh",
   dialect: "postgres",
   sql: text,
   schema: {
      fields: columns.map((column) => ({ name: column, type: "number" })),
   },
});

const FILES: Record<string, string> = {
   "base.malloy": `source: base is wh.table('s.orders')`,
   "mart.malloy": `import "base.malloy"\nsource: mart is base extend {}`,
   "deep/top.malloy": `import { mart } from "../mart.malloy"\nsource: top is mart extend {}`,
   "other.malloy": `source: other is wh.table('s.other')`,
   "sql.malloy": `source: s is wh.sql("select 1 as id")`,
};
const INPUTS = [table("s.orders"), table("s.other"), sql("select 1 as id")];

/** The package's path of a file URL under `root`. */
const pathUnder =
   (root: string) =>
   ({ href }: URL) =>
      href.startsWith(root) ? decodeURI(href.slice(root.length)) : undefined;

const given = (
   files: Record<string, string>,
   more: Partial<CompiledWith> = {},
): CompiledWith => ({
   inputs: INPUTS,
   connections: ["wh", "duckdb"],
   queriesLimited: false,
   compilerOutput: "one",
   urlOf: (file) => new URL(file, ROOT),
   pathOf: pathUnder(ROOT),
   textOf: async (file) => files[file],
   stylesOf: async () => [],
   declaresUnbound: async () => false,
   ...more,
});

/** Every file's key, by its path. */
async function keysOf(
   files: Record<string, string>,
   more?: Partial<CompiledWith>,
): Promise<Record<string, string | undefined>> {
   const keys = new ModelKeys(given(files, more));
   const found: Record<string, string | undefined> = {};
   for (const file of Object.keys(files)) found[file] = await keys.ofFile(file);
   return found;
}

/** The files whose key a change moves. */
async function moved(
   files: Record<string, string>,
   more?: Partial<CompiledWith>,
): Promise<string[]> {
   const before = await keysOf(FILES);
   const after = await keysOf(files, more);
   return Object.keys(FILES).filter((file) => before[file] !== after[file]);
}

describe("the key of a model's text", () => {
   it("is the same whichever file is asked for first", async () => {
      const forwards = await keysOf(FILES);
      const backwards = new ModelKeys(given(FILES));
      for (const file of Object.keys(FILES).reverse()) {
         expect(await backwards.ofFile(file)).toBe(forwards[file]);
      }
      expect(new Set(Object.values(forwards)).size).toBe(5);
   });

   it("moves with the text, for the file and those that import it", async () => {
      expect(
         await moved({ ...FILES, "base.malloy": `${FILES["base.malloy"]} ` }),
      ).toEqual(["base.malloy", "mart.malloy", "deep/top.malloy"]);
   });

   it("moves with a table's schema, for the files that reach the table", async () => {
      const inputs = [
         table("s.orders"),
         table("s.other", ["id", "more"]),
         sql("select 1 as id"),
      ];
      expect(await moved(FILES, { inputs })).toEqual(["other.malloy"]);
   });

   it("moves with any SQL input, for every file", async () => {
      const all = Object.keys(FILES);
      const tables = INPUTS.slice(0, 2);
      expect(
         await moved(FILES, {
            inputs: [...tables, sql("select 1 as id", ["id", "more"])],
         }),
      ).toEqual(all);
      expect(
         await moved(FILES, { inputs: [...INPUTS, sql("select 2 as id")] }),
      ).toEqual(all);
   });

   it("moves when a missing import appears", async () => {
      const { "base.malloy": _, ...without } = FILES;
      expect(await moved(without)).toEqual([
         "base.malloy",
         "mart.malloy",
         "deep/top.malloy",
      ]);
      expect(await new ModelKeys(given(FILES)).ofFile("no.malloy")).toBe(
         undefined,
      );
   });

   it("holds an import from outside the package by its URL alone", async () => {
      const importing = (url: string) =>
         keysOf({ "a.malloy": `import "${url}"` });
      const one = await importing("https://example.com/one.malloy");
      expect(one["a.malloy"]).toBeDefined();
      expect(one).not.toEqual(
         await importing("https://example.com/two.malloy"),
      );
   });

   it("finds an import whose name has a space and other letters", async () => {
      const files = {
         "my models/bäse.malloy": FILES["base.malloy"]!,
         "a.malloy": `import "my models/bäse.malloy"`,
      };
      const before = await keysOf(files);
      files["my models/bäse.malloy"] += " ";
      expect((await keysOf(files))["a.malloy"]).not.toBe(before["a.malloy"]);
   });

   it("is made for files that import each other, and moves with each of them", async () => {
      const files: Record<string, string> = {
         "a.malloy": `import "b.malloy"`,
         "b.malloy": `import "c.malloy"`,
         "c.malloy": `import "a.malloy"`,
         "self.malloy": `import "self.malloy"`,
         "over.malloy": `import "b.malloy"`,
      };
      const before = await keysOf(files);
      expect(new Set(Object.values(before)).size).toBe(5);
      for (const file of ["a.malloy", "b.malloy", "c.malloy"]) {
         const after = await keysOf({ ...files, [file]: `${files[file]} ` });
         expect(
            Object.keys(files).filter((name) => before[name] !== after[name]),
         ).toEqual(["a.malloy", "b.malloy", "c.malloy", "over.malloy"]);
      }
   });

   it("of a notebook holds what each of its cells imports and names", async () => {
      const files: Record<string, string> = {
         ...FILES,
         "book.malloynb": `>>>markdown
# Title
>>>malloy
import "other.malloy"
>>>malloy
import "base.malloy"
`,
      };
      const before = await keysOf(files);
      for (const file of ["other.malloy", "base.malloy"]) {
         const after = await keysOf({ ...files, [file]: `${files[file]} ` });
         expect(after["book.malloynb"]).not.toBe(before["book.malloynb"]);
      }
      const lacking = new ModelKeys(
         given(
            {
               "book.malloynb": `>>>malloy
source: a is wh.table('s.first')
>>>malloy
source: b is wh.table('s.orders')
>>>malloy
source: c is wh.table('s.second')
`,
            },
            { inputs: [table("s.orders")] },
         ),
      ).ofFile("book.malloynb");
      // All of them at once, so that one read of the database gives them.
      await expect(lacking).rejects.toThrow(
         'table "s.first" on "wh", table "s.second" on "wh"',
      );
   });

   it("is refused while the version's inputs lack a table or a connection", async () => {
      const lacking = (inputs: CompileInput[], file: string) =>
         new ModelKeys(given(FILES, { inputs })).ofFile(file);
      await expect(
         lacking([table("s.orders")], "other.malloy"),
      ).rejects.toThrow(InputsNotWholeError);
      await expect(lacking([], "deep/top.malloy")).rejects.toThrow(
         InputsNotWholeError,
      );
      // SQL that names its connection only.
      await expect(lacking([], "sql.malloy")).rejects.toThrow(
         InputsNotWholeError,
      );
   });

   it("is made for a text that cannot compile", async () => {
      const files = {
         "syntax.malloy": "source: is is",
         "nowhere.malloy": "source: a is nowhere.table('t')",
      };
      const keys = await keysOf(files);
      expect(Object.values(keys).every(Boolean)).toBe(true);
      // It may compile once there is such a connection.
      const { "nowhere.malloy": later } = await keysOf(files, {
         connections: ["wh", "duckdb", "nowhere"],
         inputs: [...INPUTS, table("t", ["id"], "nowhere")],
      });
      expect(later).not.toBe(keys["nowhere.malloy"]);
   });

   it("is the same whichever other connections the environment has", async () => {
      const files = {
         "one.malloy": "source: a is wh.table('s.orders')",
         "two.malloy": "import 'one.malloy'\nsource: b is a",
      };
      const keys = await keysOf(files);
      // One that no text names, added and taken away.
      expect(
         await keysOf(files, { connections: ["wh", "duckdb", "added"] }),
      ).toEqual(keys);
      expect(await keysOf(files, { connections: ["wh"] })).toEqual(keys);
   });

   it("is another once a connection that the text names is configured", async () => {
      const files = { "one.malloy": "source: a is wh.table('s.orders')" };
      const without = await keysOf(files, {
         connections: ["duckdb"],
         inputs: [sql("select 1 as id")],
      });
      expect(without["one.malloy"]).toBeDefined();
      expect(without).not.toEqual(await keysOf(files));
   });

   it("knows every table that a compile asks for, in every package", async () => {
      let keyed = 0;
      for (const dir of REPOSITORY_PACKAGES) {
         const root = pathToFileURL(dir).href + "/";
         const answer = { connection: "duckdb", dialect: "duckdb", schema: {} };
         const connection = new DuckDBConnection("duckdb", ":memory:", dir);
         const tables = connection.fetchSchemaForTables.bind(connection);
         const select = connection.fetchSchemaForSQLStruct.bind(connection);
         try {
            for (const file of malloyFilesOf(dir)) {
               if (lacksItsData(path.relative(REPOSITORY, dir))) continue;
               const inputs: CompileInput[] = [];
               connection.fetchSchemaForTables = async (asked, options) => {
                  for (const name of Object.values(asked)) {
                     inputs.push({ kind: "table", name, ...answer });
                  }
                  return tables(asked, options);
               };
               connection.fetchSchemaForSQLStruct = async (asked, options) => {
                  inputs.push({ kind: "sql", sql: asked.selectStr, ...answer });
                  return select(asked, options);
               };
               await new Runtime({ urlReader: diskReader, connection })
                  .loadModel(pathToFileURL(path.join(dir, file)))
                  .getModel();
               const keyOver = (given_: CompileInput[]) =>
                  new ModelKeys({
                     ...given({}),
                     inputs: given_,
                     urlOf: (name) => pathToFileURL(path.join(dir, name)),
                     pathOf: pathUnder(root),
                     textOf: (name) =>
                        diskReader.readURL(pathToFileURL(path.join(dir, name))),
                  }).ofFile(file.split(path.sep).join("/"));
               // Rejects when it finds a table the compile did not ask for.
               const key = await keyOver(inputs);
               // And another schema of any table the compile asked for counts.
               for (const input of inputs) {
                  const other = { ...input, schema: null };
                  const changed = inputs.map((i) => (i === input ? other : i));
                  expect(await keyOver(changed)).not.toBe(key);
               }
               keyed++;
            }
         } finally {
            await connection.close();
         }
      }
      expect(keyed).toBeGreaterThan(150);
   }, 120_000);
});
