// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package that stores nothing is loaded without reading its files a second
 * time for its tables' text addresses (`modelsOfTables`). That read follows
 * every quoted `import`, one in a comment too, which the compile does not:
 * a comment naming a directory fails it, and only it. The same holds where
 * the worker leaves the plan to the main thread (`mainThreadWorkBudgetMs`),
 * which the read would hold up.
 */

import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { memoryDuckdbConfig } from "../../../test_helpers/memory_duckdb";
import * as compile from "../../materialization/plan/build_plan_compile";
import { packageFromFolder } from "../load_package";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
   type LoadPackageOutcome,
} from "./package_load_pool";

const ROWS = 'duckdb.sql("SELECT 1 AS id")';
const cleanups: (() => Promise<unknown>)[] = [];
const outcomes: LoadPackageOutcome[] = [];

async function usePool(pool: PackageLoadPool): Promise<void> {
   await __setPackageLoadPoolForTests(pool);
   const loadPackage = pool.loadPackage.bind(pool);
   pool.loadPackage = async (request) => {
      const outcome = await loadPackage(request);
      outcomes.push(outcome);
      return outcome;
   };
}
afterEach(async () => {
   outcomes.length = 0;
   for (const cleanup of cleanups.splice(0)) await cleanup();
});
afterAll(() => __setPackageLoadPoolForTests(null));

const STORES_NOTHING = `source: plain is ${ROWS}`;
const STORES_A_TABLE = `#(materialize)\nsource: stored is ${ROWS} -> { group_by: id }`;

/** The load worker's build plan of a package whose one model is `model`. */
async function planOf(model: string): Promise<LoadPackageOutcome["buildPlan"]> {
   const dir = await fs.mkdtemp(path.join(os.tmpdir(), "stores-nothing-"));
   cleanups.push(() => fs.rm(dir, { recursive: true, force: true }));
   await fs.mkdir(path.join(dir, "folder"));
   await fs.writeFile(path.join(dir, "publisher.json"), '{ "name": "pkg" }');
   await fs.writeFile(
      path.join(dir, "m.malloy"),
      `// import "folder"\n${model}\n`,
   );
   const { malloyConfig, duckdb } = memoryDuckdbConfig();
   cleanups.push(() => duckdb.close());
   await packageFromFolder({
      environmentName: "env",
      packageName: "pkg",
      packagePath: dir,
      connections: malloyConfig,
   }).catch(() => {});
   expect(outcomes).toHaveLength(1);
   return outcomes[0].buildPlan;
}

describe("the load worker's plan", () => {
   beforeAll(() => usePool(new PackageLoadPool(1)));

   it("reads no file again for a package that stores nothing", async () => {
      expect((await planOf(STORES_NOTHING))?.ok).toBe(true);
   });

   it("reads them for one that stores a table", async () => {
      // What makes the spec above fail if the read comes back.
      expect((await planOf(STORES_A_TABLE))?.ok).toBe(false);
   });
});

describe("a plan left to the main thread", () => {
   beforeAll(() =>
      usePool(new PackageLoadPool(1, undefined, { mainThreadWorkBudgetMs: 0 })),
   );

   /** Whether each plan the main thread derived for `model` succeeded. */
   const derivedFor = async (model: string): Promise<boolean[]> => {
      const derive = compile.computeLoadPlan;
      const derived: boolean[] = [];
      const spy = spyOn(compile, "computeLoadPlan").mockImplementation(
         async (...args) => {
            try {
               const plan = await derive(...args);
               derived.push(true);
               return plan;
            } catch (error) {
               derived.push(false);
               throw error;
            }
         },
      );
      try {
         expect(await planOf(model)).toBeUndefined();
      } finally {
         spy.mockRestore();
      }
      return derived;
   };

   it("reads no file again for a package that stores nothing", async () => {
      expect(await derivedFor(STORES_NOTHING)).toEqual([true]);
   });

   it("reads them for one that stores a table", async () => {
      expect(await derivedFor(STORES_A_TABLE)).toEqual([false]);
   });
});
