// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";

import {
   measurePackageLoad,
   packageLoadTimes,
   recordPackageLoadPhaseDurations,
   resetPackageLoadMetricsForTesting,
   type PackageLoadPhase,
} from "./package_load_metrics";
import { Environment } from "./service/environment/environment";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "./test_helpers/metrics_harness";
import { writePackageFiles } from "./test_helpers/temp_package";

const METRIC = "publisher_package_load_phase_duration_ms";
const LOAD = "malloy_package_load_duration";
const PHASES: PackageLoadPhase[] = [
   "worker",
   "discovery",
   "lint",
   "entities",
   "total",
];

describe("publisher_package_load_phase_duration_ms", () => {
   let harness: MetricsHarness;
   let rootDir: string;

   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetPackageLoadMetricsForTesting();
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-phases-"));
   });

   afterEach(async () => {
      resetPackageLoadMetricsForTesting();
      await harness.shutdown();
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("records each phase under its own label, skipping one that did not run", async () => {
      recordPackageLoadPhaseDurations({ worker: 40, hydrate: 2, total: 90 });
      recordPackageLoadPhaseDurations({
         worker: 60,
         build_plan: undefined,
         total: 110,
      });
      const worker = await harness.collectHistogram(METRIC, {
         phase: "worker",
      });
      expect(worker.count).toBe(2);
      expect(worker.sum).toBe(100);
      expect(
         (await harness.collectHistogram(METRIC, { phase: "total" })).sum,
      ).toBe(200);
      expect(
         (await harness.collectHistogram(METRIC, { phase: "build_plan" }))
            .count,
      ).toBe(0);
      // The slow-load tail resolves, as on the other load histograms.
      expect(worker.boundaries[worker.boundaries.length - 1]).toBe(300_000);
   });

   it("ends the load's own metric where its models are ready, but for a failed load", async () => {
      let readyMs = 0;
      const load = (fails: boolean) => {
         const started = performance.now();
         return measurePackageLoad(
            "pkg",
            () => "compilation_error",
            async () => {
               packageLoadTimes()!.modelsReady();
               if (!fails) readyMs = performance.now() - started;
               await Bun.sleep(60);
               if (fails) throw new Error("no");
            },
         );
      };
      await load(false);
      await load(true).catch(() => {});
      const msOf = async (status: string) =>
         (await harness.collectHistogram(LOAD, { status })).sum;
      // Rounded, so up to one more.
      expect(await msOf("success")).toBeLessThan(readyMs + 2);
      expect(await msOf("compilation_error")).toBeGreaterThan(50);
   });

   it(
      "records every phase once per successful load, inside the total",
      async () => {
         const envPath = path.join(rootDir, "env");
         const dir = path.join(envPath, "pkg");
         writePackageFiles(
            dir,
            {
               "m.malloy": `source: nums is duckdb.sql("SELECT 1 as one") extend {
  measure: n is count()
  # bar_chart
  view: by_one is { group_by: one; aggregate: n }
}
`,
            },
            { manifest: { name: "pkg", description: "fixture" } },
         );
         const env = await Environment.create("testEnv", envPath, []);
         await env.addPackage("pkg");

         const sums: Partial<Record<PackageLoadPhase, number>> = {};
         for (const phase of PHASES) {
            const h = await harness.collectHistogram(METRIC, { phase });
            expect(h.count).toBe(1);
            expect(h.sum).toBeGreaterThanOrEqual(0);
            sums[phase] = h.sum;
         }
         // The stages run one after another, so none of them, nor all of them
         // together, can exceed the whole load.
         const stages = PHASES.filter((p) => p !== "total").reduce(
            (acc, p) => acc + (sums[p] ?? 0),
            0,
         );
         expect(stages).toBeLessThanOrEqual(sums.total!);
         // The older metric ends where the reports are looked for.
         const load = await harness.collectHistogram(LOAD, {
            "malloy.package": "pkg",
            status: "success",
         });
         expect(load.count).toBe(1);
         const { discovery, lint, entities, total } = sums;
         expect(load.sum + discovery! + lint! + entities!).toBeLessThanOrEqual(
            total!,
         );
      },
      { timeout: 60000 },
   );
});
