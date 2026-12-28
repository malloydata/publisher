// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A file that compiles but cannot be planned, failing inside the real load
// worker: the finding that names it reaches the main thread, which logs it,
// counts it and names the file in the package's warnings (issue #2965).
import { MalloyConfig } from "@malloydata/malloy";
import { afterAll, beforeAll, expect, it, spyOn } from "bun:test";
import { logger } from "../../logger";
import { resetMaterializationTelemetryForTesting } from "../../materialization_metrics";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../test_helpers/metrics_harness";
import { writeTempPackage } from "../../test_helpers/temp_package";
import {
   __setPackageLoadPoolForTests,
   PackageLoadPool,
} from "../package/load/package_load_pool";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import type { Package } from "../package/package";

let metrics: MetricsHarness;

beforeAll(async () => {
   metrics = await startMetricsHarness();
   resetMaterializationTelemetryForTesting();
   await __setPackageLoadPoolForTests(
      new PackageLoadPool(
         1,
         new URL(
            "../../test_helpers/unplannable_file_worker.ts",
            import.meta.url,
         ),
      ),
   );
});

afterAll(async () => {
   await __setPackageLoadPoolForTests(null);
   resetMaterializationTelemetryForTesting();
   await metrics.shutdown();
});

it("names the file the load worker could not plan, in the log, the metric and the warnings", async () => {
   const stored = (name: string) =>
      `#(materialize)\nsource: ${name} is duckdb.sql("SELECT 1 AS k") -> { group_by: k }\n`;
   const temp = writeTempPackage(
      {
         "bad.malloy": stored("unplannable"),
         "good.malloy": stored("kept"),
      },
      { name: "shop", manifest: { name: "shop" } },
   );
   const error = spyOn(logger, "error").mockImplementation(() => logger);
   let pkg: Package | undefined;
   try {
      pkg = await packageFromFolder({
         environmentName: "env",
         packageName: "shop",
         packagePath: temp.dir,
         connections: new MalloyConfig({ connections: {} }),
      });
      // This thread could plan the file, so the failure is the worker's.
      expect(pkg.isBuildPlanUnavailable()).toBe(true);
      expect(
         (pkg.getPackageMetadata().warnings ?? []).filter((w) =>
            w.code?.startsWith("build-plan-"),
         ),
      ).toEqual([
         {
            model: "bad.malloy",
            code: "build-plan-unavailable",
            message: expect.stringContaining("bad.malloy: boom"),
            severity: "error",
         },
      ]);
      const logged = (
         error.mock.calls as unknown as [string, Record<string, unknown>][]
      ).filter(([, fields]) => fields?.modelPath === "bad.malloy");
      expect(logged).toEqual([
         [
            "The build plan could not be derived because of one model file",
            expect.objectContaining({ packageName: "shop" }),
         ],
      ]);
      expect(
         await metrics.collectCounter(
            "publisher_materialization_plan_findings_total",
            { code: "plan_failed_on_model" },
         ),
      ).toBe(1);
   } finally {
      error.mockRestore();
      await pkg?.releaseConnections();
      temp.cleanup();
   }
});
