// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   observePackageStates,
   PACKAGES_GAUGE_DESCRIPTION,
   recordPackageReload,
} from "./package_state_metrics";
import { resetInstrumentsForTesting } from "../../telemetry";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../test_helpers/metrics_harness";
import { fakeOf } from "../../test_helpers/store_fakes";
import type { LoadedEnvironmentsReader } from "./environment_ports";

const environment = (loaded: number, failed: string[], stale: string[]) => ({
   countServingCopies: () => loaded,
   getFailedPackages: () => new Map(failed.map((name) => [name, "boom"])),
   getStaleCompileErrors: () => new Map(stale.map((name) => [name, {}])),
});

describe("package state metrics", () => {
   let harness: MetricsHarness;
   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetInstrumentsForTesting();
   });
   afterEach(async () => {
      await harness.shutdown();
      resetInstrumentsForTesting();
   });

   it("sums packages by state across environments at each scrape", async () => {
      const environments = [
         environment(2, ["broken"], ["edited"]),
         environment(1, [], []),
      ];
      observePackageStates(
         fakeOf<LoadedEnvironmentsReader>({
            getLoadedEnvironments: () => environments,
         }),
      );
      const values = async () => {
         const byState: Record<string, number> = {};
         for (const state of ["serving", "failed", "stale"]) {
            // One data point per state, so the filtered sum is its value.
            byState[state] = await harness.collectCounter(
               "publisher_packages",
               {
                  state,
               },
            );
         }
         return byState;
      };
      expect(await values()).toEqual({ serving: 3, failed: 1, stale: 1 });
      environments.push(environment(0, ["another"], []));
      expect((await values()).failed).toBe(2);
   });

   it("counts reloads by trigger and outcome", async () => {
      recordPackageReload("watch", "failed");
      recordPackageReload("mcp", "success");
      recordPackageReload("mcp", "success");
      const count = (trigger: string, outcome: string) =>
         harness.collectCounter("publisher_package_reloads_total", {
            trigger,
            outcome,
         });
      expect(await count("watch", "failed")).toBe(1);
      expect(await count("mcp", "success")).toBe(2);
      expect(await count("rest", "success")).toBe(0);
   });

   it("documents publisher_packages with the description it registers", () => {
      const doc = fs.readFileSync(
         path.join(__dirname, "../../../../../docs/configuration.md"),
         "utf8",
      );
      const row = doc
         .split(/\r?\n/)
         .find((line) => line.startsWith("| `publisher_packages{state}`"));
      expect(row).toBeDefined();
      // The description holds no "|", so the row splits into its cells.
      const cells = row!.split("|").map((cell) => cell.trim());
      expect(cells[3]).toBe(PACKAGES_GAUGE_DESCRIPTION);
   });
});
