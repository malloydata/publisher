// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime, type ModelDef } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as path from "path";
import { pathToFileURL } from "url";
import { compileFile, compileURL } from "../../service/core/compile_root";
import { readDefinitionOf } from "./catalog";

const PACKAGE = path.resolve("publisher_data", "env", "shop", "1.0.0");
const AT = { packagePath: PACKAGE, modelPath: "m.malloy" };

/** A model whose file has the URL `url`, with `location` on its source and its field. */
function model(url: string, location: () => object): ModelDef {
   const given = `6:region${url.length}:${url}`;
   return {
      givens: { [given]: { name: "region", id: given, location: location() } },
      contents: {
         orders: {
            type: "table",
            name: "orders",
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
   it("names each file in the package's own folder, in keys and texts", () => {
      const compiled = compileURL("m.malloy").href;
      const own = pathToFileURL(path.join(PACKAGE, "m.malloy")).href;
      const at = (url: string) => () => ({ url });
      const digest = readDefinitionOf(
         model(compiled, at(compiled)),
         "orders",
         AT,
      );
      expect(digest).toBeDefined();
      expect(digest).toBe(readDefinitionOf(model(own, at(own)), "orders"));
      expect(digest).not.toBe(
         readDefinitionOf(model(compiled, at(compiled)), "orders"),
      );
   });

   // Each field and expression has a location, and no location is part of the
   // definition. Naming them blocked the main thread at each catalog build.
   it("reads no location", () => {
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
      expect(readDefinitionOf(def, "orders", AT)).toBeDefined();
      expect(read).toBe(0);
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
                  readDefinitionOf(await compiled(compileFile, imported), "o", {
                     packagePath,
                     modelPath: "m a.malloy",
                  }),
               ).toBe(readDefinitionOf(own, "o")!);
            });
         }
      }
   });
});
