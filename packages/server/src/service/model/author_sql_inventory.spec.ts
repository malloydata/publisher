// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The load worker reads each model's author SQL (author_sql_inventory.ts) and
 * ships it with the compiled model, so the main thread only parses what it
 * lists. These pin that the worker's inventory is the one the main thread
 * would read, on every repo example and fixture that holds author SQL, that
 * a load never walks the IR for it on the main thread, and that a package
 * whose author SQL is refused is refused with exactly the text the main
 * thread's own reading gives.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, Runtime, type ModelDef } from "@malloydata/malloy";
import { afterAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { BadRequestError } from "../../errors";
import {
   loadPackageCopy,
   loadTempPackage,
} from "../../test_helpers/temp_package";
import * as inventoryModule from "./author_sql_inventory";
import { authorSqlInventory } from "./author_sql_inventory";
import { authorSqlRefusals } from "../duckdb/duckdb_lockdown";
import type { Model } from "../package/model";

const REPO = path.resolve(__dirname, "../../../../..");
const AUTHOR_SQL = /\.sql\(|sql_(number|string|boolean|date|timestamp)\(/;

/** Each package directory under `root` (one with a publisher.json) whose models hold author SQL. */
function packagesWithAuthorSql(root: string): string[] {
   const found: string[] = [];
   const holdsAuthorSql = (dir: string): boolean =>
      fs.readdirSync(dir, { withFileTypes: true }).some((entry) => {
         const p = path.join(dir, entry.name);
         if (entry.isDirectory()) {
            return entry.name !== "node_modules" && holdsAuthorSql(p);
         }
         return (
            /\.malloy(nb)?$/.test(entry.name) &&
            AUTHOR_SQL.test(fs.readFileSync(p, "utf8"))
         );
      });
   const walk = (dir: string) => {
      if (fs.existsSync(path.join(dir, "publisher.json"))) {
         if (holdsAuthorSql(dir)) found.push(dir);
         return;
      }
      for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
         if (entry.isDirectory()) walk(path.join(dir, entry.name));
      }
   };
   walk(root);
   return found.sort();
}

/** The inventory the main thread reads: the model's, with its notebook cells' queries. */
function readHere(model: Model) {
   const { runnableNotebookCells } = model as unknown as {
      runnableNotebookCells?: { modelDef?: ModelDef }[];
   };
   const modelDef = model.getModelDef()!;
   const cells = (runnableNotebookCells ?? []).flatMap(
      (cell) => cell.modelDef ?? [],
   );
   return authorSqlInventory(
      modelDef,
      cells.map((cell) => cell.queryList),
      [modelDef, ...cells],
   );
}

const PACKAGES = [
   ...packagesWithAuthorSql(path.join(REPO, "examples")),
   ...packagesWithAuthorSql(path.join(REPO, "packages/server/tests/fixtures")),
];

describe("the worker's author SQL inventory", () => {
   it("finds the repo's packages with author SQL", () => {
      expect(PACKAGES.length).toBeGreaterThan(10);
   });

   it.each(PACKAGES.map((dir) => [path.relative(REPO, dir), dir]))(
      "%s: matches the main thread's reading, and the load never reads it there",
      async (_name, dir) => {
         const spy = spyOn(inventoryModule, "authorSqlInventory");
         let loaded: Awaited<ReturnType<typeof loadPackageCopy>> | undefined;
         try {
            try {
               loaded = await loadPackageCopy(dir);
            } catch (error) {
               // A fixture that refuses to load (a compile error it is
               // there for) has no models to compare.
               expect(spy).not.toHaveBeenCalled();
               expect(error).toBeDefined();
               return;
            }
            expect(spy).not.toHaveBeenCalled();
            spy.mockRestore();
            const models = loaded.pkg
               .getModelPaths()
               .map((at) => [at, loaded!.pkg.getModel(at)!] as const);
            expect(models.length).toBeGreaterThan(0);
            for (const [modelPath, model] of models) {
               const def = model.getModelDef();
               if (!def) continue;
               expect({
                  modelPath,
                  inventory: model.authorSqlInventory(),
               }).toEqual({ modelPath, inventory: readHere(model) });
            }
            const fromMain: string[] = [];
            for (const [modelPath, model] of models) {
               fromMain.push(
                  ...(await authorSqlRefusals(modelPath, readHere(model))),
               );
            }
            // A package with a refusal does not load.
            expect(fromMain).toEqual([]);
         } finally {
            spy.mockRestore();
            await loaded?.cleanup();
         }
      },
      60_000,
   );
});

describe("a package whose author SQL is refused", () => {
   const MODEL = [
      `##! experimental.sql_functions`,
      `source: nums is duckdb.sql("SELECT 1 AS n") extend {`,
      `  dimension:`,
      `    escaped is sql_number("1) AS x; SELECT (1")`,
      `    separated is sql_number("1 -- hack: split on this")`,
      `    introspected is sql_string("(SELECT current_setting('threads'))")`,
      `    fine is sql_number("\${n} + 1")`,
      `}`,
   ].join("\n");

   let connection: DuckDBConnection | undefined;
   afterAll(async () => {
      await connection?.close();
   });

   it("is refused with the main thread's own text, every line", async () => {
      connection = new DuckDBConnection("duckdb", ":memory:");
      const runtime = new Runtime({
         connections: new FixedConnectionMap(
            new Map([["duckdb", connection]]),
            "duckdb",
         ),
      });
      const def = (await runtime.loadModel(MODEL).getModel())._modelDef;
      const expected = await authorSqlRefusals(
         "m.malloy",
         authorSqlInventory(def),
      );
      expect(expected).toHaveLength(3);

      const load = loadTempPackage({ "m.malloy": MODEL });
      const error = await load.then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(error).toBeInstanceOf(BadRequestError);
      expect((error as Error).message).toBe([...new Set(expected)].join("\n"));
   });
});
