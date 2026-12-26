// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A file compiled over the saved models of its imports is the file compiled
 * from all its texts: the same model, for every file of the example and test
 * packages that imports another.
 *
 * One thing differs, and does today: which equal objects are one object. Each
 * import is a copy of its own, so a rule that reaches a file through two imports
 * is two objects, where one compile of all the texts has one. The package load
 * hands every import out as a `structuredClone` (`ModelCacheView`), so a save is
 * held to that: the same model down to the sharing.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { CacheManager, Runtime, type ModelDef } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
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

/** Hands `imports` answers to a compile, by the URL it asks for, and keeps nothing. */
class Imports extends CacheManager {
   readonly notFound = new Set<string>();
   constructor(
      private readonly own: string,
      private readonly imports: (url: string) => Promise<ModelDef | undefined>,
   ) {
      super({ getModel: async () => undefined, setModel: async () => false });
   }
   override async getCachedModelDef(_reader: unknown, url: string) {
      if (url === this.own) return undefined;
      const modelDef = await this.imports(url);
      if (!modelDef) {
         this.notFound.add(url);
         return undefined;
      }
      return { modelDef, invalidationKeys: {} };
   }
   override async setCachedModelDef() {
      return false;
   }
}

const importsOf = (model: ModelDef): string[] => {
   const found = new Set<string>();
   const add = (tree: ModelDef["dependencies"]) => {
      for (const [url, inner] of Object.entries(tree)) {
         found.add(url);
         add(inner);
      }
   };
   add(model.dependencies);
   return [...found];
};

describe("a file compiled over its saved imports", () => {
   const root = fs.mkdtempSync(path.join(os.tmpdir(), "saved-imports-"));
   const store = new SaveStore(root);
   afterAll(() => fs.rmSync(root, { recursive: true, force: true }));

   it("is the file compiled from all its texts", async () => {
      const different: string[] = [];
      const compiledAgain = new Set<string>();
      let compared = 0;
      for (const dir of REPOSITORY_PACKAGES) {
         const connection = new DuckDBConnection("duckdb", ":memory:", dir);
         const compile = async (url: string, cacheManager?: CacheManager) =>
            (
               await new Runtime({
                  urlReader: diskReader,
                  connection,
                  cacheManager,
               })
                  .loadModel(new URL(url))
                  .getModel()
            )._modelDef;
         try {
            const whole = new Map<string, ModelDef>();
            for (const file of malloyFilesOf(dir)) {
               const name = path.relative(REPOSITORY, path.join(dir, file));
               const url = pathToFileURL(path.join(dir, file)).href;
               try {
                  whole.set(url, await compile(url));
               } catch (error) {
                  if (lacksItsData(name)) continue;
                  throw new Error(`${name} does not compile`, { cause: error });
               }
            }
            const made = new Map<string, ModelDef>();
            const saved = async (url: string) => {
               if (!made.has(url)) return undefined;
               const read = await store.get(sha256Hex(url));
               if (!read.found) throw new Error(`${url}: ${read.reason}`);
               return read.value as ModelDef;
            };
            const cloned = async (url: string) =>
               made.has(url) ? structuredClone(made.get(url)) : undefined;
            // A file after the files it imports.
            const inOrder = [...whole].sort(
               ([, a], [, b]) => importsOf(a).length - importsOf(b).length,
            );
            for (const [url, model] of inOrder) {
               const imports = new Imports(url, saved);
               const over = await compile(url, imports);
               made.set(url, over);
               await store.put(sha256Hex(url), over);
               if (importsOf(model).length === 0) continue;
               compared++;
               const name = path.relative(dir, new URL(url).pathname);
               const steady = withSteadyNames(over);
               // Written as JSON, a value says nothing of what it shares.
               if (
                  JSON.stringify(steady) !==
                  JSON.stringify(withSteadyNames(model))
               ) {
                  different.push(`${dir} ${name}: another model`);
               }
               const today = await compile(url, new Imports(url, cloned));
               const sharing = graphDifference(withSteadyNames(today), steady);
               if (sharing) different.push(`${dir} ${name}: ${sharing}`);
               for (const url of imports.notFound) {
                  compiledAgain.add(path.basename(url));
               }
            }
         } finally {
            await connection.close();
         }
      }
      expect(different).toEqual([]);
      // Malloy asks for an import by its decoded URL, and compiles a file under
      // its encoded one, so a file whose path has a space is not found.
      // Its importers compile it from its text, as they do in a load today.
      expect([...compiledAgain]).toEqual(["bäse.malloy"]);
      // A walk that found no package would pass with nothing in hand.
      expect(compared).toBeGreaterThan(100);
   }, 300_000);
});
