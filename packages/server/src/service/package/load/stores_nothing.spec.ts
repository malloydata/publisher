// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package that stores nothing is loaded without reading its files a second
 * time for its tables' text addresses (`modelsOfTables`). That read follows
 * every quoted `import`, one in a comment too, which the compile does not:
 * a comment naming a directory fails it, and only it.
 */

import { afterAll, afterEach, beforeAll, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { memoryDuckdbConfig } from "../../../test_helpers/memory_duckdb";
import { Package } from "../package";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
   type LoadPackageOutcome,
} from "./package_load_pool";

const ROWS = 'duckdb.sql("SELECT 1 AS id")';
const cleanups: (() => Promise<unknown>)[] = [];
const pool = new PackageLoadPool(1);
const outcomes: LoadPackageOutcome[] = [];

beforeAll(async () => {
   await __setPackageLoadPoolForTests(pool);
   const loadPackage = pool.loadPackage.bind(pool);
   pool.loadPackage = async (request) => {
      const outcome = await loadPackage(request);
      outcomes.push(outcome);
      return outcome;
   };
});
afterEach(async () => {
   outcomes.length = 0;
   for (const cleanup of cleanups.splice(0)) await cleanup();
});
afterAll(() => __setPackageLoadPoolForTests(null));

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
   await Package.create("env", "pkg", dir, malloyConfig).catch(() => {});
   expect(outcomes).toHaveLength(1);
   return outcomes[0].buildPlan;
}

it("reads no file again for a package that stores nothing", async () => {
   expect((await planOf(`source: plain is ${ROWS}`))?.ok).toBe(true);
});

it("reads them for one that stores a table", async () => {
   // What makes the spec above fail if the read comes back.
   const plan = await planOf(
      `#(materialize)\nsource: stored is ${ROWS} -> { group_by: id }`,
   );
   expect(plan?.ok).toBe(false);
});
