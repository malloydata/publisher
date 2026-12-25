// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import { Runtime } from "@malloydata/malloy";
import {
   countModelCompiles,
   currentCompileReason,
   exportCompileCounts,
   UNNAMED_COMPILE,
   withCompileReason,
} from "./model_compiles";
import { PackageLoadPool } from "./service/package/load/package_load_pool";
import { memoryDuckdbConfig } from "./test_helpers/memory_duckdb";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "./test_helpers/metrics_harness";
import { writeTempPackage } from "./test_helpers/temp_package";
import { resetInstrumentsForTesting } from "./telemetry";

setDefaultTimeout(60_000);

const MODEL = 'source: s is duckdb.sql("SELECT 1 AS a")';

describe("publisher_model_compiles_total", () => {
   let metrics: MetricsHarness;
   let config: ReturnType<typeof memoryDuckdbConfig>;

   const counted = (reason: string): Promise<number> =>
      metrics.collectCounter("publisher_model_compiles_total", { reason });
   const model = () =>
      new Runtime({ config: config.malloyConfig }).loadModel(MODEL);

   beforeAll(() => countModelCompiles());
   beforeEach(async () => {
      metrics = await startMetricsHarness();
      resetInstrumentsForTesting();
      config = memoryDuckdbConfig();
   });
   afterEach(async () => {
      await config.duckdb.close();
      await metrics.shutdown();
      resetInstrumentsForTesting();
   });

   it("counts a model and an extension of it, and no query over either", async () => {
      const extended = model().extendModel("source: t is s extend {}");
      await extended.loadQuery("run: t -> { select: a }").getSQL();
      await extended.loadRestrictedQuery("run: s -> { select: a }").getSQL();
      expect(await counted(UNNAMED_COMPILE)).toBe(2);
   });

   it("stands at zero for every reason before the first compile", async () => {
      exportCompileCounts();
      const series = await metrics.collectAttributes(
         "publisher_model_compiles_total",
      );
      expect(series.map(({ reason }) => String(reason)).sort()).toEqual([
         "bind",
         "build_plan",
         "capture",
         "check",
         "edit",
         "placement",
         "publish",
         "reload",
         "startup",
         "unnamed",
      ]);
      expect(
         await metrics.collectCounter("publisher_model_compiles_total"),
      ).toBe(0);
   });

   it("counts under the reason in force when the compile runs", async () => {
      // Made outside the scope, and compiled in it: Malloy compiles when asked.
      const later = model();
      await withCompileReason("bind", () => later.getModel());
      expect(await counted("bind")).toBe(1);
      expect(await counted(UNNAMED_COMPILE)).toBe(0);
   });

   it("counts what the load worker compiles under the reason of its job", async () => {
      const pool = new PackageLoadPool(1);
      const pkg = writeTempPackage({
         "one.malloy": MODEL,
         "two.malloy": 'import "one.malloy"\nsource: t is s extend {}',
      });
      try {
         await withCompileReason("publish", () =>
            pool.loadPackage({
               packagePath: pkg.dir,
               packageName: "pkg",
               environmentName: "env",
               malloyConfig: config.malloyConfig,
               defaultConnectionName: "duckdb",
            }),
         );
         expect(await counted("publish")).toBe(2);
         expect(await counted(UNNAMED_COMPILE)).toBe(0);
      } finally {
         await pool.shutdown();
         pkg.cleanup();
      }
   });
});

describe("withCompileReason", () => {
   it("lets the innermost reason count, but at startup", async () => {
      await withCompileReason("publish", () =>
         withCompileReason("bind", async () => {
            expect(currentCompileReason()).toBe("bind");
         }),
      );
      await withCompileReason("startup", () =>
         withCompileReason("publish", async () => {
            expect(currentCompileReason()).toBe("startup");
         }),
      );
   });

   it("ends with its work: what that left behind has no reason", async () => {
      let late: Promise<string> | undefined;
      await withCompileReason("startup", async () => {
         late = new Promise((resolve) =>
            setTimeout(() => resolve(currentCompileReason()), 20),
         );
      });
      expect(await late).toBe(UNNAMED_COMPILE);
   });
});
