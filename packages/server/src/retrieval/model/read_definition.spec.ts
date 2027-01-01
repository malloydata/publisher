// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime, type ModelDef } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import { compileFile, compileURL } from "../../service/core/compile_root";
import type { Package } from "../../service/package/package";
import { compileModelFiles } from "../../test_helpers/get_context_join_fixture";
import { setEventLoopYieldBudgetMsForTesting } from "../../service/core/event_loop_yield";
import {
   buildReadableCatalog,
   readDefinitionOf,
   withCatalogInput,
} from "./catalog";
import { packageIndexOf } from "./package_entities";

const PACKAGE = path.resolve("publisher_data", "env", "shop", "1.0.0");
const AT = { packagePath: PACKAGE, modelPath: "m.malloy" };

/** A model whose file has the URL `url`, with `location` on its source and its field, over `connection`. */
function model(
   url: string,
   location: () => object,
   connection = "duckdb",
   tablePath = "data/orders.csv",
): ModelDef {
   const given = `6:region${url.length}:${url}`;
   return {
      givens: { [given]: { name: "region", id: given, location: location() } },
      contents: {
         orders: {
            type: "table",
            name: "orders",
            connection,
            tablePath,
            sourceID: `orders@${url}`,
            location: location(),
            fields: [
               { name: "id", type: "number", location: location() },
               {
                  name: "seen",
                  type: "string",
                  e: { node: "given", id: given, at: location() },
                  location: location(),
               },
            ],
         },
      },
   } as unknown as ModelDef;
}

describe("the read definition of a source", () => {
   it("is made only for a source with an indexed dimension, with a turn of the event loop at each entity and each source", async () => {
      const source = (name: string, note: string) =>
         `source: ${name} is duckdb.sql("select 'x' as c") extend {
  ${note}
  dimension: d is c
}
`;
      const { pkg } = await compileModelFiles({
         "a.malloy":
            source("a", "#(index)") + source("b", "") + source("e", "#(index)"),
      });
      const index = await packageIndexOf(new WeakMap(), pkg as Package, "p");
      const budget = setEventLoopYieldBudgetMsForTesting(0);
      let turns = 0;
      let building = true;
      const count = () => {
         if (!building) return;
         turns += 1;
         setImmediate(count);
      };
      try {
         const catalog = await withCatalogInput(index, async (input) => {
            const built = buildReadableCatalog(input);
            setImmediate(count);
            return await built;
         });
         building = false;
         const read = [...catalog.sources.values()]
            .filter((s) => s.readDefinition !== undefined)
            .map((s) => s.name);
         expect(read).toEqual(["a", "e"]);
         // The definitions alone take 11.
         expect(turns).toBeGreaterThanOrEqual(4 * catalog.nodes.size);
      } finally {
         building = false;
         setEventLoopYieldBudgetMsForTesting(budget);
      }
   });

   it("is unchanged by the first note on a source, a parent or a field, and changed by a gate", async () => {
      const definition = async (base: string, own: string, field: string) => {
         const { pkg } = await compileModelFiles({
            "a.malloy": `##! experimental.givens
given: ROLE :: string
${base}
source: base is duckdb.sql("select 1 as id, 'x' as c")
${own}
source: s is base extend {
  ${field}
  dimension: e is c
}
`,
         });
         const def = (pkg as Package).getModel("a.malloy")?.getModelDef();
         return readDefinitionOf(def, "s");
      };
      const bare = await definition("", "", "");
      expect(bare).toBeDefined();
      const variants: [string, string, string][] = [
         ["#(doc) A doc.", "", ""],
         ["", "#(doc) A doc.", ""],
         ["", "", "#(index)"],
         ["#(doc) A doc.", "#(doc) A doc.", "# label=x"],
      ];
      for (const notes of variants) {
         expect(await definition(...notes)).toBe(bare!);
      }
      const gate = "#(authorize) 'analyst' = $ROLE";
      const gated = await definition("", gate, "");
      expect(gated).not.toBe(bare);
      expect(await definition("#(doc) A doc.", gate, "")).toBe(gated!);
   });

   it("names each file in the package's own folder, in keys and texts", async () => {
      const compiled = compileURL("m.malloy").href;
      const own = pathToFileURL(path.join(PACKAGE, "m.malloy")).href;
      const at = (url: string) => () => ({ url });
      const digest = await readDefinitionOf(
         model(compiled, at(compiled)),
         "orders",
         AT,
      );
      expect(digest).toBeDefined();
      expect(digest).toBe(
         await readDefinitionOf(model(own, at(own)), "orders"),
      );
      expect(digest).not.toBe(
         await readDefinitionOf(model(compiled, at(compiled)), "orders"),
      );
   });

   // A new version is a new folder. A read of a database is no version's, so it
   // is kept; a data file in the package is the version's own, so a read of it
   // is kept only while the version's data files are known and equal.
   it("is one for all versions that read the same rows", async () => {
      const url = compileURL("m.malloy").href;
      const at = () => ({ url });
      const definitionIn = (
         version: string,
         connection: string,
         dataFiles?: string,
         table?: string,
      ) =>
         readDefinitionOf(model(url, at, connection, table), "orders", {
            dataFiles,
            packagePath: path.resolve("publisher_data", "env", "shop", version),
            modelPath: "m.malloy",
         });
      expect(await definitionIn("1.0.0", "warehouse")).toBeDefined();
      expect(await definitionIn("1.0.1", "warehouse")).toBe(
         await definitionIn("1.0.0", "warehouse")!,
      );
      expect(await definitionIn("1.0.1", "warehouse", "files b")).toBe(
         await definitionIn("1.0.0", "warehouse", "files a")!,
      );
      expect(await definitionIn("1.0.1", "duckdb", "files a")).toBe(
         await definitionIn("1.0.0", "duckdb", "files a")!,
      );
      expect(await definitionIn("1.0.1", "duckdb", "files b")).not.toBe(
         await definitionIn("1.0.0", "duckdb", "files a"),
      );
      expect(await definitionIn("1.0.1", "duckdb")).not.toBe(
         await definitionIn("1.0.0", "duckdb"),
      );
      // The version's file list has no file under a dot name.
      const hidden = ".data/orders.csv";
      expect(await definitionIn("1.0.1", "duckdb", "files a", hidden)).not.toBe(
         await definitionIn("1.0.0", "duckdb", "files a", hidden),
      );
   });

   // Each field and expression has a location, and no location is part of the
   // definition. Naming them blocked the main thread at each catalog build.
   it("reads no location", async () => {
      const url = compileURL("m.malloy").href;
      let read = 0;
      const def = model(url, () =>
         Object.defineProperty({}, "url", {
            enumerable: true,
            get: () => {
               read++;
               return url;
            },
         }),
      );
      expect(await readDefinitionOf(def, "orders", AT)).toBeDefined();
      expect(read).toBe(0);
   });

   // A chain of joins holds a copy of each source in it.
   describe("of a source that joins others", () => {
      const joining = (deepest: object, name = "c") =>
         ({
            contents: {
               a: {
                  type: "table",
                  name: "a",
                  fields: [
                     { name: "id", type: "number" },
                     {
                        type: "table",
                        name: "b",
                        fields: [{ type: "table", name, fields: [deepest] }],
                     },
                     { type: "table", name: "d", fields: [] },
                  ],
               },
            },
         }) as unknown as ModelDef;
      const one = { name: "x", type: "string", e: { node: "one" } };

      it("changes with what the deepest one says, and with its name", async () => {
         const digest = await readDefinitionOf(joining(one), "a");
         expect(digest).toBeDefined();
         expect(await readDefinitionOf(joining({ ...one }), "a")).toBe(digest!);
         for (const other of [
            joining({ ...one, e: { node: "two" } }),
            joining(one, "c2"),
         ]) {
            expect(await readDefinitionOf(other, "a")).not.toBe(digest);
         }
      });

      it("gives the event loop a turn between two of the copies", async () => {
         let turns = 0;
         const maybeYield = async () => {
            turns++;
         };
         await readDefinitionOf(joining(one), "a", undefined, { maybeYield });
         // The givens, a, b, c and d.
         expect(turns).toBe(5);
      });
   });

   describe("compiled by Malloy", () => {
      const connection = new DuckDBConnection("duckdb");
      afterAll(() => connection.close());

      /** The definition of `m a.malloy`, which imports `imported`, with its files at `fileOf`. */
      const compiled = async (
         fileOf: (modelPath: string) => string,
         imported: string,
      ): Promise<ModelDef> => {
         const head = "##! experimental { givens }\n";
         const texts = new Map(
            Object.entries({
               "m a.malloy": `${head}import "${imported}"
given: own :: string is 'x'
source: o is base extend { where: region = $region and region = $own }`,
               [imported]: `${head}import "deep é.malloy"
given: region :: string is 'x'
source: base is duckdb.sql("select 'x' as region") extend { join_one: d is deep on true }`,
               "deep é.malloy": `${head}given: other :: string is 'x'
source: deep is duckdb.sql("select 'x' as r") extend { where: r = $other }`,
            }).map(([at, text]) => [
               decodeURI(pathToFileURL(fileOf(at)).href),
               text,
            ]),
         );
         const model = await new Runtime({
            connection,
            urlReader: {
               readURL: async (url) => texts.get(decodeURI(url.href)) ?? "",
            },
         })
            .loadModel(pathToFileURL(fileOf("m a.malloy")))
            .getModel();
         return model._modelDef;
      };

      // The digest of a version's data files leaves out dot names, the
      // manifest and model text, so a source that may read one shares nothing.
      const reads: [text: string, shared: boolean][] = [
         [`duckdb.table("data/a.csv")`, true],
         [`duckdb.sql("""select *, 2 * n as m from 'data/a.csv'""")`, true],
         [`duckdb.table("data/a.csv") -> { group_by: n }`, true],
         [`duckdb.table("**/*.csv")`, false],
         [`duckdb.sql("""select * from '**/*.csv'""")`, false],
         [`duckdb.sql("""select * from '?hid/b.csv'""")`, false],
         [`duckdb.sql("""select * from '[.]hid/b.csv'""")`, false],
         [`duckdb.table(".hid/b.csv")`, false],
         [`duckdb.sql("""from read_json('publisher.json')""")`, false],
         [`duckdb.table("publisher.json")`, false],
         [`duckdb.sql("""from read_text('m.malloy')""")`, false],
         [`duckdb.table("**/*.csv") -> { group_by: n }`, false],
         [`duckdb.sql("""from read_csv($$data/a.csv$$)""")`, false],
         [`duckdb.sql("""from read_csv($p$**/*.csv$p$)""")`, false],
         [`duckdb.sql("""select name from publisher.json""")`, false],
         [`duckdb.sql("""select 1 as n /* m.malloy */""")`, false],
         [`duckdb.sql("""select 1 as n /* m.malloynb */""")`, false],
      ];
      for (const [text, shared] of reads) {
         it(`${shared ? "is one" : "differs"} for two versions with equal data files, reading ${text}`, async () => {
            const dir = fs.mkdtempSync(path.join(os.tmpdir(), "read-def-"));
            const reader = new DuckDBConnection("duckdb", ":memory:", dir);
            try {
               for (const [file, body] of Object.entries({
                  "data/a.csv": "n\n1\n",
                  ".hid/b.csv": "n\n2\n",
                  "publisher.json": `{"name":"shop","version":"1.0.0"}`,
                  "m.malloy": "",
               })) {
                  fs.mkdirSync(path.dirname(path.join(dir, file)), {
                     recursive: true,
                  });
                  fs.writeFileSync(path.join(dir, file), body);
               }
               const compiledModel = await new Runtime({
                  connection: reader,
                  urlReader: {
                     readURL: async () =>
                        `source: o is ${text} extend { measure: c is count() * 2 }`,
                  },
               })
                  .loadModel(compileURL("m.malloy"))
                  .getModel();
               const [one, two] = await Promise.all(
                  ["1.0.0", "1.0.1"].map((version) =>
                     readDefinitionOf(compiledModel._modelDef, "o", {
                        packagePath: path.resolve("publisher_data", version),
                        modelPath: "m.malloy",
                        dataFiles: "equal",
                     }),
                  ),
               );
               expect(one).toBeDefined();
               expect(one === two).toBe(shared);
            } finally {
               await reader.close();
               fs.rmSync(dir, { recursive: true, force: true });
            }
         });
      }

      // Stored values are found by this digest, so one that differs from the
      // package's own folder's has them read again after an upgrade.
      for (const folder of ["plain", "a b é"]) {
         for (const imported of ["base.malloy", "ba se.malloy"]) {
            it(`is that of a compile in the package's own folder "${folder}", importing "${imported}"`, async () => {
               const packagePath = path.resolve("publisher_data", folder);
               const own = await compiled(
                  (at) => path.join(packagePath, at),
                  imported,
               );
               expect(
                  await readDefinitionOf(
                     await compiled(compileFile, imported),
                     "o",
                     {
                        packagePath,
                        modelPath: "m a.malloy",
                     },
                  ),
               ).toBe(await readDefinitionOf(own, "o")!);
            });
         }
      }
   });
});
