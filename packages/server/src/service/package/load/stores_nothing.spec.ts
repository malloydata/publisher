// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package that stores nothing is loaded without reading its files a second
 * time for its tables' text addresses (`modelsOfTables`). That read follows
 * every quoted `import`, one in a comment too, which the compile does not:
 * a comment naming a directory fails it, and only it.
 */

import { afterEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { memoryDuckdbConfig } from "../../../test_helpers/memory_duckdb";
import { loadJob } from "../../../test_helpers/load_job";
import { usePackageLoadPool } from "../../../test_helpers/temp_package";
import type { LoadPackageOutcome } from "./package_load_pool";

usePackageLoadPool();

const ROWS = 'duckdb.sql("SELECT 1 AS id")';
const cleanups: (() => Promise<unknown>)[] = [];

afterEach(async () => {
   for (const cleanup of cleanups.splice(0)) await cleanup();
});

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
   return (await loadJob(dir, malloyConfig, { computeBuildPlan: true }))
      .buildPlan;
}

describe("the load worker's plan", () => {
   it("reads no file again for a package that stores nothing", async () => {
      expect((await planOf(STORES_NOTHING))?.ok).toBe(true);
   });

   it("reads them for one that stores a table", async () => {
      // What makes the spec above fail if the read comes back.
      expect((await planOf(STORES_A_TABLE))?.ok).toBe(false);
   });
});
