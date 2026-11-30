// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The operator signals that tally work across a pass and report it once:
 * `materialization.reclaim.finished` over a reclaim pass, a simulation's
 * read tally, the legs' compile reports, the plan findings' count and a
 * query pin's left-out tables.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../logger";
import { resetMaterializationTelemetryForTesting } from "../../materialization_metrics";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../test_helpers/metrics_harness";
import { makeSnapshot, pin, type Binding } from "./domain/binding";
import {
   recordDropTables,
   recordStorageTableRetained,
   reportPlanDiagnostics,
   reportReclaimKept,
   withReclaimReport,
} from "./run/run_telemetry";
import {
   compileStarted,
   observeCompiles,
   reportedVariantCompile,
} from "./serve/compile_timing";
import { ReadBudget } from "./simulation_facts";
import { countingExclusions } from "../model_serving";

let harness: MetricsHarness;

beforeEach(async () => {
   harness = await startMetricsHarness();
   resetMaterializationTelemetryForTesting();
});

afterEach(async () => {
   resetMaterializationTelemetryForTesting();
   await harness.shutdown();
});

describe("materialization.reclaim.finished", () => {
   it("logs what one pass dropped, failed to drop, kept and retained, once", async () => {
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         await withReclaimReport(
            "renamed",
            { environmentName: "env", packageName: "pkg", runId: "run-1" },
            async () => {
               recordDropTables("success", "storage", "reclaim");
               recordDropTables("success", "database", "reclaim");
               reportReclaimKept();
               // A pass run inside another counts in the outer one.
               await withReclaimReport("failed_run", {}, async () => {
                  recordStorageTableRetained();
               });
            },
         );
         const finished = (spy: typeof info) =>
            (spy.mock.calls as unknown as [string, unknown][]).filter(
               ([message]) => message === "materialization.reclaim.finished",
            );
         expect(finished(warn)).toEqual([]);
         expect(finished(info)).toEqual([
            [
               "materialization.reclaim.finished",
               {
                  pass: "renamed",
                  environmentName: "env",
                  packageName: "pkg",
                  runId: "run-1",
                  dropped: 2,
                  failed: 0,
                  kept: 1,
                  retained: 1,
                  durationMs: expect.any(Number),
               },
            ],
         ]);
         // The drops are still counted on their own metric.
         expect(
            await harness.collectCounter(
               "publisher_materialization_drop_tables_total",
               { occasion: "reclaim" },
            ),
         ).toBe(2);
      } finally {
         info.mockRestore();
         warn.mockRestore();
      }
   });

   it("warns when a drop failed, and logs nothing for a pass that touched no table", async () => {
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         await withReclaimReport("startup", {}, async () => undefined);
         await withReclaimReport(
            "version_archived",
            { packageName: "pkg", versionId: "1.0.0" },
            async () => recordDropTables("failure", "database", "reclaim"),
         );
         const messages = [...info.mock.calls, ...warn.mock.calls].map(
            ([message]) => message as unknown,
         );
         expect(
            messages.filter((m) => m === "materialization.reclaim.finished"),
         ).toHaveLength(1);
         expect(
            (warn.mock.calls as unknown as unknown[][])[0]?.[1],
         ).toMatchObject({
            pass: "version_archived",
            dropped: 0,
            failed: 1,
         });
      } finally {
         info.mockRestore();
         warn.mockRestore();
      }
   });
});

describe("a simulation's read budget", () => {
   it("tallies each read: answered, failed, timed out, or never started", async () => {
      const budget = new ReadBudget(60_000, 5);
      await budget.run(async () => 1);
      await expect(
         budget.run(async () => {
            throw new Error("refused");
         }),
      ).rejects.toThrow("refused");
      await budget.run(() => new Promise(() => {}));
      const spent = new ReadBudget(0, 5);
      await spent.run(async () => 1);
      expect(budget.tally).toEqual({
         read: 1,
         failed: 1,
         timedOut: 1,
         budgetSpent: 0,
      });
      expect(spent.tally).toEqual({
         read: 0,
         failed: 0,
         timedOut: 0,
         budgetSpent: 1,
      });
   });
});

describe("the legs' compile reports", () => {
   it("reaches the observer the pipeline installs, which times and counts it", async () => {
      // query_serving.ts installs the production observer on import.
      await import("../query_serving");
      compileStarted("served")("worker", "compiled");
      await reportedVariantCompile("view", async () => ({ error: "boom" }));
      // A refusal never compiled: not reported.
      await reportedVariantCompile("query", async () => ({ refusal: "no" }));
      await expect(
         reportedVariantCompile("rollup", async () => {
            throw new Error("threw");
         }),
      ).rejects.toThrow("threw");
      const points = await harness.collectAttributes(
         "publisher_served_copy_compile_duration_ms",
      );
      expect(points).toEqual(
         expect.arrayContaining([
            { leg: "served", where: "worker", outcome: "compiled" },
            { leg: "view", where: "inline", outcome: "failed" },
            { leg: "rollup", where: "inline", outcome: "failed" },
         ]),
      );
      expect(points).toHaveLength(3);
   });

   it("reports each end once, to the observer installed last", () => {
      const ends: string[] = [];
      const previous = observeCompiles({
         started: (leg) => (where, outcome) =>
            ends.push(`${leg}:${where}:${outcome}`),
      });
      try {
         compileStarted("rollup")("inline", "compiled");
         expect(ends).toEqual(["rollup:inline:compiled"]);
      } finally {
         // Back to the pipeline's.
         if (previous) observeCompiles(previous);
      }
   });
});

describe("the plan findings' count", () => {
   it("counts each finding by its code as it is logged", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         reportPlanDiagnostics(
            [
               {
                  code: "connection_digest_skipped",
                  level: "warn",
                  message:
                     "Skipping connection digest; connection did not resolve",
                  fields: { connectionName: "gone" },
               },
               {
                  code: "connection_digest_skipped",
                  level: "warn",
                  message:
                     "Skipping connection digest; connection did not resolve",
                  fields: { connectionName: "also_gone" },
               },
            ],
            "pkg",
         );
      } finally {
         warn.mockRestore();
      }
      expect(
         await harness.collectCounter(
            "publisher_materialization_plan_findings_total",
            { code: "connection_digest_skipped" },
         ),
      ).toBe(2);
      expect(
         await harness.collectCounter(
            "publisher_materialization_connection_digest_skipped_total",
         ),
      ).toBe(2);
   });
});

describe("a query pin's left-out tables", () => {
   const stale = {
      kind: "persist",
      tier: "storage",
      sourceName: "orders",
      sourceIDs: ["orders@m"],
      destinationName: "lake",
      virtualHandle: "eid-orders",
      tablePath: "lake.t_orders",
      schema: [],
      freshAsOf: new Date(0).toISOString(),
      freshnessWindowSeconds: 1,
      freshnessFallback: "live",
   } as unknown as Binding;

   it("counts a stale table a lookup finds once per query, however often it is looked up", async () => {
      const snapshot = makeSnapshot([stale], {});
      const first = countingExclusions(pin(snapshot, new Date()));
      expect(first.tableFor("orders@m", "persist").state).toBe("stale");
      expect(first.tableFor("orders@m", "persist").state).toBe("stale");
      const second = countingExclusions(pin(snapshot, new Date()));
      second.tableFor("orders@m", "persist");
      // Nothing for a table no lookup reached.
      expect(countingExclusions(pin(snapshot, new Date())).fresh).toEqual([]);
      expect(
         await harness.collectCounter(
            "publisher_materialization_pin_excluded_total",
            { reason: "stale" },
         ),
      ).toBe(2);
   });
});
