// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A bounded scheduler: the runs it starts are capped, and a schedule held
// by a run that does not end, or failing every fire, is reported. Several
// packages on a clock the test moves, each with its own slot and runs that
// build in the background for as long as the test says.

import { describe, expect, it, spyOn } from "bun:test";
import {
   BadRequestError,
   EnvironmentNotFoundError,
   MaterializationConflictError,
   MaterializationNotFoundError,
} from "../../../errors";
import { logger } from "../../../logger";
import { resetMaterializationTelemetryForTesting } from "../../../materialization_metrics";
import { startMetricsHarness } from "../../../test_helpers/metrics_harness";
import type { EnvironmentStore } from "../../server_root/environment_store";
import { CronEvaluator } from "./cron_evaluator";
import type { MaterializationService } from "./materialization_service";
import { MaterializationScheduler } from "./materialization_scheduler";

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const T0 = Date.UTC(2026, 0, 1, 0, 0, 0);
const HOURLY = "0 * * * *";

const hhmm = (ms: number) => new Date(ms).toISOString().slice(11, 16);

type Outcome = "MANIFEST_FILE_READY" | "FAILED" | "CANCELLED";

interface FakeRun {
   id: string;
   packageName: string;
   createdAt: Date;
   settlesAt: number;
   outcome: Outcome;
   trigger: "scheduler" | "on_demand";
   metadata: Record<string, unknown> | null;
}

/**
 * Packages in sweep order, each with an hourly schedule (or its own) and a
 * last fire, and a service whose runs hold their package's one slot until
 * they settle.
 */
function harness(opts: {
   packages: {
      name: string;
      lastFireAt?: Date | null;
      cron?: string;
      manifestLocation?: string;
      policyWarnings?: string[];
   }[];
   maxRuns?: number;
   buildMs?: number;
}) {
   const { buildMs = 10 * MINUTE } = opts;
   let now = T0;
   let next = 0;
   const runs: FakeRun[] = [];
   const statusOf = (r: FakeRun) => (now < r.settlesAt ? "PENDING" : r.outcome);
   /** Per package, how its next scheduler runs settle, in order. */
   const planned = new Map<
      string,
      { outcome: Outcome; ms?: number; metadata?: Record<string, unknown> }[]
   >();
   /** What the next scheduler creates throw instead of starting a run. */
   const createFaults: Error[] = [];
   /** What every run read throws while set. */
   const readFault: { error?: Error } = {};

   function startRun(
      packageName: string,
      trigger: FakeRun["trigger"],
      ms = buildMs,
      outcome: Outcome = "MANIFEST_FILE_READY",
      metadata: Record<string, unknown> | null = null,
   ): FakeRun {
      const run: FakeRun = {
         id: `run-${++next}`,
         packageName,
         createdAt: new Date(now),
         settlesAt: now + ms,
         outcome,
         trigger,
         metadata,
      };
      runs.push(run);
      return run;
   }

   const service = {
      createMaterialization: async (_env: string, packageName: string) => {
         const fault = createFaults.shift();
         if (fault) throw fault;
         const holder = runs.find(
            (r) => r.packageName === packageName && now < r.settlesAt,
         );
         if (holder) {
            throw new MaterializationConflictError("busy", {
               materializationId: holder.id,
            });
         }
         const plan = planned.get(packageName)?.shift();
         const run = startRun(
            packageName,
            "scheduler",
            plan?.ms ?? buildMs,
            plan?.outcome,
            plan?.metadata ?? null,
         );
         return { id: run.id, status: "PENDING", createdAt: run.createdAt };
      },
      getMaterialization: async (_env: string, _pkg: string, id: string) => {
         if (readFault.error) throw readFault.error;
         const run = runs.find((r) => r.id === id);
         if (!run) throw new MaterializationNotFoundError(`no ${id}`);
         return {
            id: run.id,
            status: statusOf(run),
            createdAt: run.createdAt,
            error: run.outcome === "FAILED" ? "boom" : null,
            metadata: run.metadata,
            manifest:
               run.outcome === "FAILED" && now >= run.settlesAt
                  ? { failures: { s: { code: "warehouse_error" } } }
                  : null,
         };
      },
      getLatestScheduledFireAt: async (_env: string, packageName: string) => {
         const pkg = opts.packages.find((p) => p.name === packageName);
         return pkg?.lastFireAt === undefined
            ? new Date(T0 - HOUR)
            : pkg.lastFireAt;
      },
   } as unknown as MaterializationService;

   const env = {
      getEnvironmentName: () => "e",
      getLoadedPackages: () =>
         opts.packages.map((p) => ({
            getPackageName: () => p.name,
            getPackageMetadata: () => ({
               materialization: { schedule: p.cron ?? HOURLY },
               manifestLocation: p.manifestLocation ?? null,
            }),
            persistencePolicyWarnings: () => p.policyWarnings ?? [],
         })),
      peekVersion: () => undefined,
      getVersionService: () => null,
   };
   const store = {
      getLoadedEnvironments: () => [env],
   } as unknown as EnvironmentStore;
   const scheduler = new MaterializationScheduler(
      store,
      service,
      { tickIntervalMs: MINUTE, maxRuns: opts.maxRuns },
      new CronEvaluator(),
      () => 0,
      () => now,
   );
   return {
      scheduler,
      runs,
      planned,
      createFaults,
      readFault,
      startRun,
      /** The scheduler's runs, as `package@hh:mm`, in the order they began. */
      started: () =>
         runs
            .filter((r) => r.trigger === "scheduler")
            .map((r) => `${r.packageName}@${hhmm(+r.createdAt)}`),
      /** The scheduler's runs not yet settled. */
      inFlight: () =>
         runs.filter((r) => r.trigger === "scheduler" && now < r.settlesAt)
            .length,
      at(ms: number) {
         now = ms;
      },
      async tickAt(ms: number) {
         now = ms;
         await scheduler.tick(ms);
      },
      async minutes(fromMs: number, toMs: number) {
         for (let ms = fromMs; ms <= toMs; ms += MINUTE) await this.tickAt(ms);
      },
   };
}

const names = (n: number) =>
   Array.from({ length: n }, (_, i) => ({ name: `p${i + 1}` }));

describe("MaterializationScheduler: the cap on scheduled runs in flight", () => {
   it("starts at most maxRuns runs, and fires the rest as runs settle, each once", async () => {
      const h = harness({ packages: names(5), maxRuns: 2 });
      let most = 0;
      for (let ms = T0; ms <= T0 + 40 * MINUTE; ms += MINUTE) {
         await h.tickAt(ms);
         most = Math.max(most, h.inFlight());
      }
      expect(most).toBe(2);
      expect(h.started()).toEqual([
         "p1@00:00",
         "p2@00:00",
         "p3@00:10",
         "p4@00:10",
         "p5@00:20",
      ]);
   });

   it("coalesces the instants a capped schedule waits through into one fire", async () => {
      // One run at a time, and a build of 90 minutes: p2's 00:00 waits
      // behind p1's run, and its 01:00 passes while it waits.
      const h = harness({
         packages: names(2),
         maxRuns: 1,
         buildMs: 90 * MINUTE,
      });
      await h.minutes(T0, T0 + 2 * HOUR);
      expect(h.started()).toEqual(["p1@00:00", "p2@01:30"]);
   });

   it("fires the most overdue schedule first", async () => {
      // p1 is first in sweep order but due at 00:00; p2 has been due
      // since 23:00 (a fire missed while down).
      const h = harness({
         packages: [
            { name: "p1" },
            { name: "p2", lastFireAt: new Date(T0 - 2 * HOUR) },
         ],
         maxRuns: 1,
      });
      await h.tickAt(T0);
      expect(h.started()).toEqual(["p2@00:00"]);
      await h.minutes(T0 + MINUTE, T0 + 10 * MINUTE);
      expect(h.started()).toEqual(["p2@00:00", "p1@00:10"]);
   });

   it("does not count or hold back a run the scheduler did not start", async () => {
      const h = harness({ packages: names(1), maxRuns: 1 });
      // A manual run of another package is in flight.
      h.startRun("other", "on_demand", 3 * HOUR);
      await h.tickAt(T0);
      expect(h.started()).toEqual(["p1@00:00"]);
   });

   it("frees a run's place under the cap once its environment is gone, and keeps it on any other read failure", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const h = harness({
            packages: names(2),
            maxRuns: 1,
            buildMs: 3 * HOUR,
         });
         await h.tickAt(T0);
         expect(h.started()).toEqual(["p1@00:00"]);
         // A read that fails for a reason that may clear keeps it counted.
         h.readFault.error = new Error("store busy");
         await h.tickAt(T0 + MINUTE);
         expect(h.started()).toEqual(["p1@00:00"]);
         // Its environment was deleted: nothing is left to count.
         h.readFault.error = new EnvironmentNotFoundError("e is gone");
         await h.tickAt(T0 + 2 * MINUTE);
         h.readFault.error = undefined;
         expect(h.started()).toEqual(["p1@00:00", "p2@00:02"]);
      } finally {
         warn.mockRestore();
      }
   });

   it("fires every due schedule at once with no cap (0)", async () => {
      const h = harness({ packages: names(5), maxRuns: 0 });
      await h.tickAt(T0);
      expect(h.started()).toHaveLength(5);
      // With no cap the runs in flight are still counted, and still
      // forgotten as they settle.
      await h.tickAt(T0 + MINUTE);
      expect(h.scheduler.schedulerStatus(T0 + MINUTE).inFlight).toBe(5);
      await h.tickAt(T0 + 11 * MINUTE);
      expect(h.scheduler.schedulerStatus(T0 + 11 * MINUTE).inFlight).toBe(0);
   });

   it("logs the first hold of a capped schedule at info, a wait past one interval at warn once, and the rest at debug", async () => {
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      const debug = spyOn(logger, "debug").mockImplementation(() => logger);
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const h = harness({ packages: names(2), maxRuns: 1 });
         await h.minutes(T0, T0 + 3 * MINUTE);
         const capped = (calls: unknown[][]) =>
            (calls as [string, Record<string, unknown>][]).filter(
               ([m, f]) =>
                  m === "materialization.schedule.skipped" &&
                  f?.reason === "at_capacity",
            );
         expect(capped(info.mock.calls)).toEqual([
            [
               "materialization.schedule.skipped",
               {
                  reason: "at_capacity",
                  environmentName: "e",
                  packageName: "p2",
                  versionId: undefined,
                  maxRuns: 1,
               },
            ],
         ]);
         expect(capped(debug.mock.calls)).toHaveLength(2);
         // Waited past one sweep interval at the cap: warned once.
         expect(capped(warn.mock.calls)).toEqual([
            [
               "materialization.schedule.skipped",
               {
                  reason: "at_capacity",
                  environmentName: "e",
                  packageName: "p2",
                  versionId: undefined,
                  maxRuns: 1,
                  waitedMs: 2 * MINUTE,
               },
            ],
         ]);
      } finally {
         info.mockRestore();
         debug.mockRestore();
         warn.mockRestore();
      }
   });
});

describe("MaterializationScheduler: a stuck schedule", () => {
   it("is stuck once one run holds it through two of its instants, warned once, and not stopped", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      try {
         // A 3-hour build on an hourly cron: 01:00 is held behind it, and
         // at 02:00 the same run still holds it.
         const h = harness({ packages: names(1), buildMs: 3 * HOUR });
         await h.minutes(T0, T0 + 2 * HOUR - MINUTE);
         expect(h.scheduler.schedules(T0 + 2 * HOUR - MINUTE)).toEqual([
            { environmentName: "e", packageName: "p1" },
         ]);
         await h.minutes(T0 + 2 * HOUR, T0 + 2 * HOUR + 30 * MINUTE);
         expect(h.scheduler.schedules(T0 + 2 * HOUR + 30 * MINUTE)).toEqual([
            {
               environmentName: "e",
               packageName: "p1",
               stuck: {
                  runId: "run-1",
                  since: new Date(T0 + 2 * HOUR),
                  runningForMs: 2 * HOUR + 30 * MINUTE,
               },
            },
         ]);
         const stuck = (
            warn.mock.calls as unknown as [string, object][]
         ).filter(([m]) => m === "materialization.schedule.stuck");
         expect(stuck).toEqual([
            [
               "materialization.schedule.stuck",
               {
                  environmentName: "e",
                  packageName: "p1",
                  runId: "run-1",
                  runningForMs: 2 * HOUR,
                  heldSince: "2026-01-01T01:00:00.000Z",
               },
            ],
         ]);
         // Nothing stopped it: it settles at 03:00, the schedule is no
         // longer stuck, and the held occurrence fires.
         await h.minutes(T0 + 2 * HOUR + 31 * MINUTE, T0 + 3 * HOUR);
         expect(h.scheduler.schedules(T0 + 3 * HOUR)).toEqual([
            { environmentName: "e", packageName: "p1" },
         ]);
         expect(h.started()).toEqual(["p1@00:00", "p1@03:00"]);
         const unstuck = (
            info.mock.calls as unknown as [string, object][]
         ).filter(([m]) => m === "materialization.schedule.unstuck");
         expect(unstuck).toEqual([
            [
               "materialization.schedule.unstuck",
               {
                  environmentName: "e",
                  packageName: "p1",
                  runId: "run-1",
                  ranForMs: 3 * HOUR,
               },
            ],
         ]);
      } finally {
         warn.mockRestore();
         info.mockRestore();
      }
   });

   it("counts stuck schedules on publisher_materialization_schedules", async () => {
      const metrics = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      const h = harness({ packages: names(2), buildMs: 3 * HOUR });
      // Started for its gauge; the spec drives the sweeps.
      h.scheduler.start();
      try {
         await h.minutes(T0, T0 + 2 * HOUR);
         expect(
            await metrics.collectGaugePoints(
               "publisher_materialization_schedules",
            ),
         ).toEqual([
            { attributes: { state: "armed" }, value: 0 },
            { attributes: { state: "due" }, value: 0 },
            { attributes: { state: "held" }, value: 0 },
            { attributes: { state: "stuck" }, value: 2 },
            { attributes: { state: "disarmed" }, value: 0 },
            { attributes: { state: "failing" }, value: 0 },
         ]);
      } finally {
         h.scheduler.stop();
         resetMaterializationTelemetryForTesting();
         await metrics.shutdown();
      }
   });
});

describe("MaterializationScheduler: a failing schedule", () => {
   const failed = (n: number) =>
      Array.from({ length: n }, () => ({
         outcome: "FAILED" as const,
         metadata: { errorRetryable: false },
      }));

   it("warns once at three failed fires in a row, keeps firing on its cron, and recovers on a commit", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      try {
         const h = harness({ packages: names(1) });
         h.planned.set("p1", failed(4));
         await h.minutes(T0, T0 + 3 * HOUR + 15 * MINUTE);
         // Never disarmed: every instant fired.
         expect(h.started()).toEqual([
            "p1@00:00",
            "p1@01:00",
            "p1@02:00",
            "p1@03:00",
         ]);
         expect(h.scheduler.schedules()).toEqual([
            {
               environmentName: "e",
               packageName: "p1",
               failureStreak: {
                  count: 4,
                  lastRunId: "run-4",
                  code: "warehouse_error",
               },
            },
         ]);
         const failing = (warn.mock.calls as unknown as [string, object][])
            .filter(([m]) => m === "materialization.schedule.failing")
            .map(([, f]) => f);
         expect(failing).toEqual([
            {
               environmentName: "e",
               packageName: "p1",
               failureStreak: 3,
               runId: "run-3",
               code: "warehouse_error",
            },
         ]);
         // The 04:00 run commits: the streak ends.
         await h.minutes(
            T0 + 3 * HOUR + 16 * MINUTE,
            T0 + 4 * HOUR + 15 * MINUTE,
         );
         expect(h.scheduler.schedules()).toEqual([
            { environmentName: "e", packageName: "p1" },
         ]);
         expect(info.mock.calls as unknown[][]).toContainEqual([
            "materialization.schedule.recovered",
            { environmentName: "e", packageName: "p1", failedFires: 4 },
         ]);
      } finally {
         warn.mockRestore();
         info.mockRestore();
      }
   });

   it("counts a create refused for a reason that does not clear, and a run the deadline stopped", async () => {
      const h = harness({ packages: names(1) });
      h.createFaults.push(new BadRequestError("the model does not compile"));
      h.planned.set("p1", [
         {
            outcome: "FAILED",
            metadata: {
               timedOut: true,
               errorCode: "RUN_TIMED_OUT",
               errorRetryable: false,
            },
         },
      ]);
      await h.minutes(T0, T0 + HOUR + 15 * MINUTE);
      expect(h.scheduler.schedules()[0].failureStreak).toEqual({
         count: 2,
         lastRunId: "run-1",
         code: "RUN_TIMED_OUT",
      });
   });

   it("does not count a run a shutdown or restart interrupted, and keeps the streak it had", async () => {
      const h = harness({ packages: names(1) });
      h.planned.set("p1", [
         { outcome: "FAILED", metadata: { errorRetryable: false } },
         {
            outcome: "FAILED",
            metadata: { errorCode: "RUN_INTERRUPTED", errorRetryable: true },
         },
      ]);
      await h.minutes(T0, T0 + HOUR + 15 * MINUTE);
      expect(h.scheduler.schedules()[0].failureStreak).toEqual({
         count: 1,
         lastRunId: "run-1",
         code: "warehouse_error",
      });
   });

   it("does not count a run that was stopped", async () => {
      const h = harness({ packages: names(1) });
      h.planned.set("p1", [
         { outcome: "FAILED", metadata: { errorRetryable: false } },
         { outcome: "CANCELLED" },
      ]);
      await h.minutes(T0, T0 + HOUR + 15 * MINUTE);
      expect(h.scheduler.schedules()[0].failureStreak?.count).toBe(1);
   });

   it("reports failing schedules on publisher_materialization_schedules", async () => {
      const metrics = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      const h = harness({ packages: names(2) });
      h.planned.set("p1", failed(3));
      h.scheduler.start();
      try {
         await h.minutes(T0, T0 + 2 * HOUR + 15 * MINUTE);
         expect(
            await metrics.collectGaugePoints(
               "publisher_materialization_schedules",
            ),
         ).toEqual([
            { attributes: { state: "armed" }, value: 2 },
            { attributes: { state: "due" }, value: 0 },
            { attributes: { state: "held" }, value: 0 },
            { attributes: { state: "stuck" }, value: 0 },
            { attributes: { state: "disarmed" }, value: 0 },
            { attributes: { state: "failing" }, value: 1 },
         ]);
      } finally {
         h.scheduler.stop();
         resetMaterializationTelemetryForTesting();
         await metrics.shutdown();
      }
   });
});

describe("MaterializationScheduler: runs that never end fill the cap", () => {
   it("reports each schedule whose own run fills the cap as stuck, and warns once of each schedule starved at the cap", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      const metrics = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      // Six schedules, a cap of 4, and runs that never settle.
      const h = harness({
         packages: names(6),
         maxRuns: 4,
         buildMs: 1000 * HOUR,
      });
      h.scheduler.start();
      try {
         await h.minutes(T0, T0 + 5 * HOUR);
         expect(h.started()).toEqual([
            "p1@00:00",
            "p2@00:00",
            "p3@00:00",
            "p4@00:00",
         ]);
         const stuck = h.scheduler
            .schedules()
            .filter((s) => s.stuck)
            .map((s) => s.packageName);
         expect(stuck).toEqual(["p1", "p2", "p3", "p4"]);
         const calls = warn.mock.calls as unknown as [
            string,
            Record<string, unknown>,
         ][];
         expect(
            calls
               .filter(([m]) => m === "materialization.schedule.stuck")
               .map(([, f]) => [f.packageName, f.heldSince]),
         ).toEqual(
            ["p1", "p2", "p3", "p4"].map((p) => [
               p,
               "2026-01-01T01:00:00.000Z",
            ]),
         );
         expect(
            calls
               .filter(
                  ([m, f]) =>
                     m === "materialization.schedule.skipped" &&
                     f.reason === "at_capacity",
               )
               .map(([, f]) => f.packageName),
         ).toEqual(
            // p5 and p6 never fired; p1 to p4 wait at the cap from 01:00 too.
            ["p5", "p6", "p1", "p2", "p3", "p4"],
         );
         expect(
            await metrics.collectGaugePoints(
               "publisher_materialization_schedules",
            ),
         ).toContainEqual({ attributes: { state: "stuck" }, value: 4 });
      } finally {
         h.scheduler.stop();
         warn.mockRestore();
         resetMaterializationTelemetryForTesting();
         await metrics.shutdown();
      }
   });
});

describe("MaterializationScheduler: the state each schedule reports", () => {
   const p1 = { environmentName: "e", packageName: "p1" };

   it("reports armed, due, held behind its run, stuck, and each fire's outcome", async () => {
      const h = harness({ packages: names(1) });
      h.planned.set("p1", [{ outcome: "MANIFEST_FILE_READY", ms: 3 * HOUR }]);
      // Declared, and no sweep has armed it yet.
      expect(h.scheduler.scheduleStatus(p1, HOURLY)).toEqual({
         cron: HOURLY,
         state: "armed",
         failureStreak: 0,
      });
      // Armed from its recorded fire at 23:00.
      await h.tickAt(T0 - 30 * MINUTE);
      expect(h.scheduler.scheduleStatus(p1, HOURLY, T0 - 30 * MINUTE)).toEqual({
         cron: HOURLY,
         state: "armed",
         nextFireAt: "2026-01-01T00:00:00.000Z",
         lastFireAt: "2025-12-31T23:00:00.000Z",
         failureStreak: 0,
      });
      expect(h.scheduler.scheduleStatus(p1, HOURLY, T0).state).toBe("due");
      await h.tickAt(T0);
      expect(h.scheduler.scheduleStatus(p1, HOURLY, T0)).toEqual({
         cron: HOURLY,
         state: "armed",
         nextFireAt: "2026-01-01T01:00:00.000Z",
         lastFireAt: "2026-01-01T00:00:00.000Z",
         lastRunId: "run-1",
         lastOutcome: "fired",
         failureStreak: 0,
      });
      // 01:00 comes while run-1 builds: held behind it.
      await h.tickAt(T0 + HOUR);
      expect(h.scheduler.scheduleStatus(p1, HOURLY, T0 + HOUR)).toMatchObject({
         state: "held",
         heldBy: "run-1",
         lastOutcome: "held",
         lastFireAt: "2026-01-01T01:00:00.000Z",
      });
      // Held through 02:00 as well: stuck.
      await h.tickAt(T0 + 2 * HOUR);
      expect(
         h.scheduler.scheduleStatus(p1, HOURLY, T0 + 2 * HOUR),
      ).toMatchObject({ state: "stuck", heldBy: "run-1" });
      // run-1 commits at 03:00, and the held occurrence fires.
      await h.tickAt(T0 + 3 * HOUR);
      const after = h.scheduler.scheduleStatus(p1, HOURLY, T0 + 3 * HOUR);
      expect(after).toMatchObject({
         state: "armed",
         lastRunId: "run-2",
         lastOutcome: "fired",
      });
      expect(after.heldBy).toBeUndefined();
      // run-2 commits.
      await h.tickAt(T0 + 3 * HOUR + 30 * MINUTE);
      expect(
         h.scheduler.scheduleStatus(p1, HOURLY, T0 + 3 * HOUR + 30 * MINUTE),
      ).toMatchObject({ lastRunId: "run-2", lastOutcome: "committed" });
   });

   it("reports a failed run and its streak", async () => {
      const h = harness({ packages: names(1) });
      h.planned.set("p1", [
         { outcome: "FAILED", metadata: { errorRetryable: false } },
      ]);
      await h.minutes(T0, T0 + 15 * MINUTE);
      expect(
         h.scheduler.scheduleStatus(p1, HOURLY, T0 + 15 * MINUTE),
      ).toMatchObject({
         state: "armed",
         lastRunId: "run-1",
         lastOutcome: "failed",
         failureStreak: 1,
      });
   });

   it("reports a schedule held by the cap on runs in flight as held at_capacity", async () => {
      const h = harness({ packages: names(2), maxRuns: 1 });
      await h.tickAt(T0);
      const p2 = h.scheduler.scheduleStatus(
         { environmentName: "e", packageName: "p2" },
         HOURLY,
         T0,
      );
      expect(p2).toMatchObject({
         state: "held",
         reason: "at_capacity",
         nextFireAt: "2026-01-01T00:00:00.000Z",
      });
      expect(p2.heldBy).toBeUndefined();
   });

   it("reports a declared schedule it does not arm as disarmed, with why", async () => {
      const h = harness({
         packages: [
            { name: "hosted", manifestLocation: "gs://b/manifest.json" },
            { name: "policy", policyWarnings: ["schedule beside a window"] },
            { name: "badcron", cron: "every hour" },
         ],
      });
      await h.tickAt(T0);
      const of = (packageName: string, cron = HOURLY) =>
         h.scheduler.scheduleStatus(
            { environmentName: "e", packageName },
            cron,
         );
      expect(of("hosted")).toEqual({
         cron: HOURLY,
         state: "disarmed",
         reason: "host_owned",
         failureStreak: 0,
      });
      expect(of("policy")).toMatchObject({
         state: "disarmed",
         reason: "invalid_policy",
      });
      expect(of("badcron", "every hour")).toMatchObject({
         state: "disarmed",
         reason: "invalid_cron",
      });
      // None fired, and none is armed.
      expect(h.started()).toEqual([]);
      expect(h.scheduler.schedules()).toEqual([]);
   });

   it("counts each fire by its outcome: fired, held, and retried", async () => {
      const metrics = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      try {
         const h = harness({ packages: names(2), maxRuns: 1 });
         h.planned.set("p1", [
            { outcome: "FAILED", metadata: { errorRetryable: true } },
         ]);
         // 00:00: p1 fires, p2 is held by the cap (counted once, however
         // many sweeps it waits); p1's run fails at 00:10 and is retried.
         await h.minutes(T0, T0 + 30 * MINUTE);
         const count = (outcome: string) =>
            metrics.collectCounter(
               "publisher_materialization_scheduled_fires_total",
               { outcome },
            );
         expect(h.started()).toEqual(["p1@00:00", "p2@00:10", "p1@00:20"]);
         expect(await count("fired")).toBe(2);
         expect(await count("retried")).toBe(1);
         expect(await count("held")).toBe(2);
      } finally {
         resetMaterializationTelemetryForTesting();
         await metrics.shutdown();
      }
   });

   it("counts its schedules by state for /status, failing beside the rest", async () => {
      const h = harness({
         packages: [
            ...names(3),
            { name: "policy", policyWarnings: ["schedule beside a window"] },
         ],
         maxRuns: 1,
      });
      await h.tickAt(T0);
      expect(h.scheduler.schedulerStatus(T0)).toEqual({
         enabled: true,
         intervalMs: MINUTE,
         maxRuns: 1,
         inFlight: 1,
         schedules: {
            armed: 1,
            due: 0,
            held: 2,
            stuck: 0,
            disarmed: 1,
            failing: 0,
         },
      });
   });

   it("reports a schedule a host's refusal disarmed until a fire is accepted", async () => {
      const h = harness({ packages: names(1) });
      h.createFaults.push(
         new MaterializationConflictError("a host owns it", undefined, false),
      );
      await h.tickAt(T0);
      expect(h.scheduler.scheduleStatus(p1, HOURLY, T0)).toEqual({
         cron: HOURLY,
         state: "disarmed",
         reason: "host_owned",
         lastFireAt: "2026-01-01T00:00:00.000Z",
         lastOutcome: "host_owned",
         failureStreak: 0,
      });
      await h.tickAt(T0 + HOUR);
      expect(h.scheduler.scheduleStatus(p1, HOURLY, T0 + HOUR)).toMatchObject({
         state: "armed",
         lastOutcome: "fired",
      });
   });
});
