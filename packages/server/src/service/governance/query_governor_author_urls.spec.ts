// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
   type ModelDef,
} from "@malloydata/malloy";
import { afterAll, expect, it } from "bun:test";
import { testFileURL } from "../../test_helpers/test_file_url";
import { FileImports } from "../model/file_imports";
import { isCallerAuthored } from "./caller_joins";
import { QueryGovernor, type GovernorHost } from "./query_governor";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

/** The URLs a governor of `top.malloy`, which reaches `file` through another, takes for the model's own. */
async function authorUrls(file: string) {
   const at = (name: string) => testFileURL("pkg", name);
   const connections = new FixedConnectionMap(
      new Map([["duckdb", conn]]),
      "duckdb",
   );
   const model = await new Runtime({
      urlReader: new InMemoryURLReader(
         new Map([
            [at(file), `source: deep is duckdb.sql("select 1 as id")\n`],
            [
               at("mid.malloy"),
               `import "${file}"\nsource: mid is deep extend {}\n`,
            ],
            [
               at("top.malloy"),
               `import "mid.malloy"\nsource: top is mid extend {}\n`,
            ],
         ]),
      ),
      connections,
      cacheManager: new FileImports({ connections }),
   })
      .loadModel(new URL(at("top.malloy")))
      .getModel();
   const modelDef: ModelDef = model._modelDef;
   const urlsOf = (def: ModelDef) =>
      new QueryGovernor({
         modelDef: () => def,
         sources: () => undefined,
         filterMap: () => new Map(),
      } as Partial<GovernorHost> as GovernorHost)["authorUrls"]();
   return {
      at,
      // Malloy lists each file in `modelAnnotations` too, by the URL it was compiled
      // under. Without that list, the imports alone name the file, decoded.
      each: [urlsOf(modelDef), urlsOf({ ...modelDef, modelAnnotations: {} })],
   };
}

it.each([
   "plain.malloy",
   "a b.malloy",
   "é.malloy",
   "a~b.malloy",
   "a[1].malloy",
])(
   "takes a place in %s, an import of an import, for the model's own",
   async (file) => {
      const { each, at } = await authorUrls(file);
      for (const urls of each) {
         const isCallers = (url: string) =>
            isCallerAuthored(
               {
                  url,
                  range: { start: { line: 0 } },
               },
               { kind: "query", text: "" },
               urls,
            );
         expect(isCallers(at(file))).toBe(false);
         expect(isCallers(at("other.malloy"))).toBe(true);
         expect(isCallers("internal://query/1")).toBe(true);
      }
   },
);
