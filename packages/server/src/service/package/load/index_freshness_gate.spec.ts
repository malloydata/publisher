// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The load worker walks the models' `#(index)` dimensions for the freshness
 * checks (`LoadPackageResult.indexFreshness`) only for a job that reads them,
 * a package compile (`withIndexFreshness`), not on every served load.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import { Environment } from "../../environment/environment";
import { parsePackageName } from "../../core/identity";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
   getPackageLoadPool,
} from "./package_load_pool";

const MODEL = `source: orders is duckdb.sql("SELECT 1 AS id, 'a' AS category") extend {
  primary_key: id
  #(index)
  dimension: cat is category
}
`;

let root: string;

beforeEach(async () => {
   root = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-index-gate-"));
});

afterEach(async () => {
   await __setPackageLoadPoolForTests(null);
   await fs.rm(root, { recursive: true, force: true }).catch(() => {});
});

/** A fresh pool that notes each load's `indexFreshness`. */
async function notingPool(): Promise<unknown[]> {
   await __setPackageLoadPoolForTests(new PackageLoadPool(1, undefined, {}));
   const pool = getPackageLoadPool();
   const loadPackage = pool.loadPackage.bind(pool);
   const seen: unknown[] = [];
   pool.loadPackage = async (request) => {
      const outcome = await loadPackage(request);
      seen.push(outcome.indexFreshness);
      return outcome;
   };
   return seen;
}

describe("the worker's #(index) freshness walk", () => {
   it("is skipped for a served load", async () => {
      const seen = await notingPool();
      const envPath = path.join(root, "env");
      writePackageFiles(path.join(envPath, "pkg"), { "m.malloy": MODEL });
      const env = await Environment.create("env", envPath, []);
      try {
         env.registerConfiguredPackage("pkg");
         await env.getPackage(parsePackageName("pkg"));
      } finally {
         await env.closeAllConnections();
      }
      expect(seen.length).toBeGreaterThan(0);
      expect(seen.every((s) => s === undefined)).toBe(true);
   });

   it("runs for a job that asks for it, as a package compile does", async () => {
      const seen = await notingPool();
      const envPath = path.join(root, "env");
      const pkgPath = path.join(envPath, "pkg");
      writePackageFiles(pkgPath, { "m.malloy": MODEL });
      const env = await Environment.create("env", envPath, []);
      try {
         env.registerConfiguredPackage("pkg");
         const pkg = await env.getPackage(parsePackageName("pkg"));
         seen.length = 0;
         await getPackageLoadPool().loadPackage({
            packagePath: pkg.getPackagePath(),
            packageName: "pkg",
            environmentName: "env",
            malloyConfig: pkg.getMalloyConfig(),
            defaultConnectionName: "duckdb",
            computeBuildPlan: true,
            withIndexFreshness: true,
         });
      } finally {
         await env.closeAllConnections();
      }
      // The walk's fact for the `#(index)` dimension, not merely an array:
      // an opted-in job that walked nothing would answer `[]`.
      expect(seen[0]).toEqual([
         expect.objectContaining({
            model: "m.malloy",
            source: "orders",
            field: "cat",
         }),
      ]);
   });
});
