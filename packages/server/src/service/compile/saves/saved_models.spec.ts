// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every model of the example packages and the test packages, compiled, saved
 * and read back: the same values, and the same objects shared.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime, type ModelDef } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { fileURLToPath, pathToFileURL } from "url";
import { sha256Hex } from "../../address/digest";
import { graphDifference } from "./object_graph";
import { SaveStore } from "./save_store";

const REPOSITORY = path.resolve(import.meta.dir, "../../../../../..");
const PACKAGES = ["examples", "packages/server/tests/fixtures"].flatMap((dir) =>
   fs
      .readdirSync(path.join(REPOSITORY, dir), {
         recursive: true,
         encoding: "utf8",
      })
      .filter((file) => path.basename(file) === "publisher.json")
      .map((file) => path.join(REPOSITORY, dir, path.dirname(file)))
      .sort(),
);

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
      for (const dir of PACKAGES) {
         const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
         try {
            const runtime = new Runtime({
               urlReader: {
                  readURL: async (url) =>
                     fs.readFileSync(fileURLToPath(url), "utf8"),
               },
               connection: duckdb,
            });
            const files = fs
               .readdirSync(dir, { recursive: true, encoding: "utf8" })
               .filter((file) => file.endsWith(".malloy"));
            for (const file of files) {
               const name = path.relative(REPOSITORY, path.join(dir, file));
               let compiled: ModelDef;
               try {
                  compiled = (
                     await runtime
                        .loadModel(pathToFileURL(path.join(dir, file)))
                        .getModel()
                  )._modelDef;
               } catch (error) {
                  // Its data is downloaded, not kept in the repository.
                  if (name.includes("feederwatch")) continue;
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
   }, 120_000);
});
