// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every model of the example packages and the test packages, compiled, saved
 * and read back: the same values, and the same objects shared.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime, type ModelDef } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import {
   diskReader,
   lacksItsData,
   malloyFilesOf,
   REPOSITORY,
   REPOSITORY_PACKAGES,
} from "../../../test_helpers/repository_packages";
import { withSteadyNames } from "../../../test_helpers/steady_names";
import { sha256Hex } from "../../address/digest";
import { graphDifference } from "./object_graph";
import { SaveStore } from "./save_store";
import { savedFailureOf, savedModelOf, type SavedModel } from "./saved_model";

/** Any shape the packages may lack: records, arrays, parameters, nests, shared gates. */
const MODEL = `
##! experimental { parameters givens }
given: region :: string is 'west'
source: base is duckdb.sql("SELECT 1 AS id, 'a' AS kind, [1, 2] AS xs, {'a': 1, 'b': [{'c': 2}]} AS rec, DATE '2024-01-01' AS d") extend {
   primary_key: id
   # label="Kind"
   dimension: shouted is upper(kind)
   dimension: recent is d > @2023-06
   measure: n is count()
}
#(authorize) "true"
source: gated is base extend { where: id > 0 and kind != $region }
source: wide is gated extend {
   join_one: base with id
   join_one: other is gated with id
   view: by_kind is { group_by: kind, base.shouted; aggregate: n; nest: d2 is { group_by: id, d.month; limit: 3 } }
}
source: cut(cap::number is 5) is base extend { where: id < cap }
query: from_query is wide -> { group_by: kind; aggregate: n }
source: staged is from_query extend { measure: total is n.sum() }
query: q is wide -> by_kind
`;

async function saved(
   runtime: Runtime,
   connection: DuckDBConnection,
   dir: string,
   file: string,
): Promise<SavedModel> {
   const at = path.join(dir, file);
   const text = fs.readFileSync(at, "utf8");
   return savedModelOf(runtime.loadModel(pathToFileURL(at)), {
      path: file,
      compiledAt: { file: at, folder: dir },
      text,
      styles: {},
      texts: new Map([[at, text]]),
      connections: { lookupConnection: async () => connection },
      queriesLimited: false,
   });
}

describe("a compiled model, saved and read back", () => {
   const root = fs.mkdtempSync(path.join(os.tmpdir(), "saved-models-"));
   const store = new SaveStore(root);
   let connection: DuckDBConnection;
   beforeAll(() => {
      connection = new DuckDBConnection("duckdb", ":memory:");
   });
   afterAll(async () => {
      await connection.close();
      fs.rmSync(root, { recursive: true, force: true });
   });

   const throughTheStore = async (name: string, model: unknown) => {
      const key = sha256Hex(name);
      await store.put(key, model);
      const read = await store.get(key);
      if (!read.found) throw new Error(`${name}: ${read.reason}`);
      return read.value;
   };

   it("answers a query with the same SQL", async () => {
      const runtime = new Runtime({ connection });
      const compiled = (await runtime.loadModel(MODEL).getModel())._modelDef;
      const read = (await throughTheStore("inline", compiled)) as ModelDef;
      expect(graphDifference(compiled, read)).toBeUndefined();
      for (const query of [
         "wide -> by_kind",
         "cut(cap is 3) -> { group_by: recent; aggregate: n }",
         "staged -> { aggregate: total }",
         "base -> { group_by: rec.b.c, xs.each }",
      ]) {
         const sqlOver = (model: ModelDef) =>
            runtime
               ._loadModelFromModelDef(model)
               .loadQuery(`run: ${query}`)
               .getSQL();
         expect(await sqlOver(read)).toBe(await sqlOver(compiled));
      }
   });

   it("is the same model, for every model of every package", async () => {
      const different: string[] = [];
      let same = 0;
      for (const dir of REPOSITORY_PACKAGES) {
         const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
         try {
            const runtime = new Runtime({
               urlReader: diskReader,
               connection: duckdb,
            });
            for (const file of malloyFilesOf(dir)) {
               const name = path.relative(REPOSITORY, path.join(dir, file));
               let compiled: SavedModel;
               try {
                  compiled = await saved(runtime, duckdb, dir, file);
               } catch (error) {
                  if (lacksItsData(name)) continue;
                  throw new Error(`${name} does not compile`, { cause: error });
               }
               const read = await throughTheStore(name, compiled);
               const difference = graphDifference(compiled, read);
               if (difference) different.push(`${name}: ${difference}`);
               else same++;
            }
         } finally {
            await duckdb.close();
         }
      }
      expect(different).toEqual([]);
      // A walk that found no package would pass with nothing in hand.
      expect(same).toBeGreaterThan(150);
   }, 300_000);

   it("differs between two compiles only in the names drawn at random", async () => {
      const dir = path.join(REPOSITORY, "examples/storefront");
      const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
      try {
         const once = async () =>
            withSteadyNames(
               await saved(
                  new Runtime({ urlReader: diskReader, connection: duckdb }),
                  duckdb,
                  dir,
                  "storefront.malloy",
               ),
            );
         expect(graphDifference(await once(), await once())).toBeUndefined();
      } finally {
         await duckdb.close();
      }
   });
});

describe("why a text does not compile", () => {
   const textOf = async () => undefined;
   const failureOf = async (text: string) => {
      const connection = new DuckDBConnection("duckdb", ":memory:");
      const connections = { lookupConnection: async () => connection };
      const materializer = new Runtime({ connection }).loadModel(text);
      try {
         await savedModelOf(materializer, {
            path: "m.malloy",
            compiledAt: { file: "/m.malloy", folder: "/" },
            text,
            styles: {},
            texts: new Map(),
            connections,
            queriesLimited: false,
         });
      } catch (error) {
         return await savedFailureOf(error, {
            texts: new Map(),
            textOf,
            connections,
         });
      } finally {
         await connection.close();
      }
      throw new Error("it compiles");
   };

   it("is saved for a compile error and for a refused rule", async () => {
      const { failed } = await failureOf("source: a is missing");
      expect(failed.status).toBe(424);
      expect(failed.problems).toHaveLength(1);
      const refused = await failureOf(
         "#(authorize)\nsource: a is duckdb.sql('select 1 as id')",
      );
      expect(refused.failed.message).toContain("authorize");
   });

   it("is not saved when the stack ran out in the reading of a filter", async () => {
      const text =
         "#(filter) name=kind dimension=kind type=equal\n" +
         "source: a is duckdb.sql(\"select 'x' as kind\")";
      await expect(failureOf(text)).rejects.toThrow("it compiles");
      const trim = String.prototype.trim;
      const spied = spyOn(String.prototype, "trim").mockImplementation(
         function (this: string) {
            if (
               this.startsWith("#(filter)") &&
               new Error().stack?.includes("parseFilterAnnotation")
            ) {
               throw new RangeError("Maximum call stack size exceeded.");
            }
            return trim.call(this);
         },
      );
      try {
         await expect(failureOf(text)).rejects.toBeInstanceOf(RangeError);
      } finally {
         spied.mockRestore();
      }
   });

   it.each([
      Object.assign(new Error("no space"), { code: "ENOSPC" }),
      new RangeError("Maximum call stack size exceeded."),
   ])("is never a failure of the server: %p", async (full) => {
      await expect(
         savedFailureOf(full, {
            texts: new Map(),
            textOf,
            connections: { lookupConnection: () => Promise.reject(full) },
         }),
      ).rejects.toBe(full);
   });
});
