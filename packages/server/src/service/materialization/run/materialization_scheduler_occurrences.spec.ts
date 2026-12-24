// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A scheduled occurrence is never lost (freshness Decision 8): each route
// one used to be lost by, on a clock the test moves and runs that build in
// the background for as long as the test says.

import { describe, expect, it, spyOn } from "bun:test";
import {
   AdmissionRefusedError,
   BadRequestError,
   MaterializationConflictError,
   MaterializationNotFoundError,
} from "../../../errors";
import { logger } from "../../../logger";
import type { EnvironmentStore } from "../../server_root/environment_store";
import { CronEvaluator } from "./cron_evaluator";
import type { MaterializationService } from "./materialization_service";
import { MaterializationScheduler } from "./materialization_scheduler";

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const T0 = Date.UTC(2026, 0, 1, 0, 0, 0);
const HOURLY = "0 * * * *";

const hhmm = (ms: number) => new Date(ms).toISOString().slice(11, 16);

interface FakeRun {
   id: string;
   createdAt: Date;
   /** When the run settles, and how. */
   settlesAt: number;
   outcome: "MANIFEST_FILE_READY" | "FAILED";
   trigger: "scheduler" | "on_demand";
   metadata: Record<string, unknown> | null;
}

/**
 * One package `p` with an hourly schedule, and a service whose runs hold the
 * package's one slot until they settle: a create while one is active is
 * refused with the conflict the real slot answers, naming the active run.
 */
function harness(
   opts: {
      buildMs?: number;
      /** The retry jitter's source; none by default. */
      random?: () => number;
      /** The newest scheduler fire before the scheduler starts. */
      lastFireAt?: Date | null;
   } = {},
) {
   const { buildMs = 10 * MINUTE, lastFireAt = new Date(T0 - HOUR) } = opts;
   let now = T0;
   let next = 0;
   const runs: FakeRun[] = [];
   const active = () => runs.find((r) => now < r.settlesAt);
   const statusOf = (r: FakeRun) => (now < r.settlesAt ? "PENDING" : r.outcome);

   function startRun(
      trigger: FakeRun["trigger"],
      ms = buildMs,
      outcome: FakeRun["outcome"] = "MANIFEST_FILE_READY",
      metadata: Record<string, unknown> | null = null,
   ): FakeRun {
      const run: FakeRun = {
         id: `run-${++next}`,
         createdAt: new Date(now),
         settlesAt: now + ms,
         outcome,
         trigger,
         metadata,
      };
      runs.push(run);
      return run;
   }

   /** What the next scheduler create does instead of starting a run. */
   const createFaults: Error[] = [];
   /** How many reads of the last fire fail before one answers. */
   const anchorFaults = { remaining: 0 };
   /** Whether the package is loaded, which a spec may change. */
   const loaded = { value: true };
   /** The package's cron, which a spec may edit. */
   const cron = { value: HOURLY };
   /** With `next` set, the next read of the last fire waits for `release`. */
   const anchorStall: { next: boolean; release?: () => void } = {
      next: false,
   };
   /** How the next scheduler runs settle, in order; then the default. */
   const plannedOutcomes: {
      outcome: FakeRun["outcome"];
      metadata?: Record<string, unknown>;
   }[] = [];

   /** How long the next create that fails takes before it fails. */
   const slowFault = { ms: 0 };
   /** Creates asked for, whatever each answered. */
   const creates = { count: 0 };
   /**
    * With `next` set, a run read (after `skip` more) waits until `release`
    * is called: a sweep that stalls in its read while other sweeps go on.
    */
   const stall: { next: boolean; skip: number; release?: () => void } = {
      next: false,
      skip: 0,
   };

   const service = {
      createMaterialization: async () => {
         creates.count++;
         const fault = createFaults.shift();
         if (fault) {
            // The create takes this long before it fails (a version load).
            now += slowFault.ms;
            slowFault.ms = 0;
            throw fault;
         }
         const holder = active();
         if (holder) {
            throw new MaterializationConflictError("busy", {
               materializationId: holder.id,
            });
         }
         const planned = plannedOutcomes.shift();
         const run = startRun(
            "scheduler",
            buildMs,
            planned?.outcome,
            planned?.metadata ?? null,
         );
         return {
            id: run.id,
            status: "PENDING",
            createdAt: run.createdAt,
         };
      },
      getMaterialization: async (_env: string, _pkg: string, id: string) => {
         if (stall.next && stall.skip-- <= 0) {
            stall.next = false;
            await new Promise<void>((resolve) => (stall.release = resolve));
         }
         const run = runs.find((r) => r.id === id);
         if (!run) throw new MaterializationNotFoundError(`no ${id}`);
         return {
            id: run.id,
            status: statusOf(run),
            createdAt: run.createdAt,
            error: null,
            metadata: run.metadata,
            mode:
               typeof run.metadata?.mode === "string"
                  ? run.metadata.mode
                  : null,
         };
      },
      getLatestScheduledFireAt: async () => {
         if (anchorStall.next) {
            anchorStall.next = false;
            await new Promise<void>(
               (resolve) => (anchorStall.release = resolve),
            );
         }
         if (anchorFaults.remaining > 0) {
            anchorFaults.remaining--;
            throw new Error("store busy");
         }
         return lastFireAt;
      },
   } as unknown as MaterializationService;

   const pkg = {
      getPackageName: () => "p",
      getPackageMetadata: () => ({
         materialization: { schedule: cron.value },
         manifestLocation: null,
      }),
      persistencePolicyWarnings: () => [],
   };
   const env = {
      getEnvironmentName: () => "e",
      getLoadedPackages: () => (loaded.value ? [pkg] : []),
      peekVersion: () => undefined,
      getVersionService: () => null,
   };
   const store = {
      getLoadedEnvironments: () => [env],
   } as unknown as EnvironmentStore;
   const scheduler = new MaterializationScheduler(
      store,
      service,
      { tickIntervalMs: MINUTE },
      new CronEvaluator(),
      // No jitter unless asked: retries land on the minute the specs name.
      opts.random ?? (() => 0),
      () => now,
   );
   return {
      runs,
      startRun,
      createFaults,
      creates,
      slowFault,
      stall,
      /** Start a sweep without waiting for it. */
      sweepAt(ms: number) {
         now = ms;
         return scheduler.tick(ms);
      },
      anchorFaults,
      anchorStall,
      cron,
      loaded,
      plannedOutcomes,
      /** The scheduler's runs, by when each began. */
      started: () =>
         runs
            .filter((r) => r.trigger === "scheduler")
            .map((r) => hhmm(+r.createdAt)),
      /** Move the clock without a sweep. */
      at(ms: number) {
         now = ms;
      },
      async tickAt(ms: number) {
         now = ms;
         await scheduler.tick(ms);
      },
      /** A sweep every minute, from `fromMs` through `toMs`. */
      async minutes(fromMs: number, toMs: number) {
         for (let ms = fromMs; ms <= toMs; ms += MINUTE) await this.tickAt(ms);
      },
   };
}

describe("MaterializationScheduler: a due occurrence behind a running build", () => {
   it("fires once when the run holding the slot settles, instead of dropping the occurrence", async () => {
      // An hourly cron and a 70-minute build: each occurrence comes due
      // while the previous run still holds the slot.
      const h = harness({ buildMs: 70 * MINUTE });
      await h.minutes(T0, T0 + 3 * HOUR);
      // 01:00 is held behind the 00:00 run and fires when it settles at
      // 01:10; 02:00 behind that one, firing at 02:20; 03:00 is still held.
      expect(h.started()).toEqual(["00:00", "01:10", "02:20"]);
   });

   it("fires a held occurrence once, however many instants pass behind one run", async () => {
      const h = harness({ buildMs: 10 * MINUTE });
      await h.tickAt(T0); // fires 00:00
      // A manual run, created before 01:00, holds the slot for three hours.
      await h.tickAt(T0 + 30 * MINUTE);
      h.startRun("on_demand", 3 * HOUR);
      await h.minutes(T0 + 31 * MINUTE, T0 + 4 * HOUR - MINUTE);
      // 01:00, 02:00 and 03:00 coalesce into one fire when it settles at 03:30.
      expect(h.started()).toEqual(["00:00", "03:30"]);
   });

   it("counts a run that began after the occurrence came due and committed as covering it", async () => {
      const h = harness();
      await h.tickAt(T0); // fires 00:00; done by 00:10
      // A manual run begins at 01:00, before the sweep that finds 01:00 due
      // (a late sweep), and commits at 01:15: it builds what 01:00 would.
      h.at(T0 + HOUR);
      h.startRun("on_demand", 15 * MINUTE);
      await h.minutes(T0 + HOUR + MINUTE, T0 + 2 * HOUR - MINUTE);
      expect(h.started()).toEqual(["00:00"]);
      await h.tickAt(T0 + 2 * HOUR);
      expect(h.started()).toEqual(["00:00", "02:00"]);
   });

   it("does not count a run that built only some sources, or a host's tables, as covering it", async () => {
      for (const metadata of [
         { sourceNames: ["orders"] },
         { mode: "orchestrated" },
      ]) {
         const h = harness();
         await h.tickAt(T0);
         h.at(T0 + HOUR);
         h.startRun("on_demand", 15 * MINUTE, "MANIFEST_FILE_READY", metadata);
         await h.minutes(T0 + HOUR + MINUTE, T0 + HOUR + 20 * MINUTE);
         expect(h.started()).toEqual(["00:00", "01:15"]);
      }
   });

   it("fires a held occurrence when the run that covered its instant failed", async () => {
      const h = harness();
      await h.tickAt(T0);
      h.at(T0 + HOUR);
      h.startRun("on_demand", 15 * MINUTE, "FAILED");
      await h.minutes(T0 + HOUR + MINUTE, T0 + HOUR + 20 * MINUTE);
      expect(h.started()).toEqual(["00:00", "01:15"]);
   });

   it("changes nothing from a sweep whose read of the held run returns after another sweep released the hold", async () => {
      const h = harness({ buildMs: 70 * MINUTE });
      await h.minutes(T0, T0 + HOUR + 9 * MINUTE); // 01:00 held behind run-1
      // Sweep A reads run-1 at 01:10, as the run its fire created and then
      // as the run the occurrence is held behind, and stalls in the second.
      h.stall.next = true;
      h.stall.skip = 1;
      const a = h.sweepAt(T0 + HOUR + 10 * MINUTE);
      await Bun.sleep(1);
      // Other sweeps release the hold, fire at 01:11, and at 02:00 hold
      // 02:00 behind that run.
      await h.minutes(T0 + HOUR + 11 * MINUTE, T0 + 2 * HOUR);
      expect(h.started()).toEqual(["00:00", "01:11"]);
      const creates = h.creates.count;
      h.stall.release!();
      await a;
      // The new hold stands: no create until its run settles at 02:21.
      await h.minutes(T0 + 2 * HOUR + MINUTE, T0 + 2 * HOUR + 20 * MINUTE);
      expect(h.creates.count).toBe(creates);
      await h.tickAt(T0 + 2 * HOUR + 21 * MINUTE);
      expect(h.started()).toEqual(["00:00", "01:11", "02:21"]);
   });

   it("warns once per hold, naming the run, and fires when the run is gone", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const h = harness({ buildMs: 70 * MINUTE });
         await h.minutes(T0, T0 + HOUR + 5 * MINUTE);
         const held = (warn.mock.calls as unknown as [string, object][]).filter(
            ([m]) => m === "materialization.schedule.skipped",
         );
         expect(held).toEqual([
            [
               "materialization.schedule.skipped",
               {
                  reason: "run_active",
                  environmentName: "e",
                  packageName: "p",
                  versionId: undefined,
                  heldBy: "run-1",
               },
            ],
         ]);
         // The run's record is deleted while it holds the occurrence.
         h.runs.splice(0, 1);
         await h.tickAt(T0 + HOUR + 6 * MINUTE);
         expect(h.started()).toEqual(["01:06"]);
      } finally {
         warn.mockRestore();
      }
   });
});

describe("MaterializationScheduler: overlapping first sweeps", () => {
   it("arms a schedule once when a sweep's read of its last fire returns after another sweep armed it", async () => {
      // A restart at 00:20, with 00:00 missed while down.
      const h = harness({ lastFireAt: new Date(T0 - HOUR) });
      // The catch-up's run fails, so no run covers a second arming's fire.
      h.plannedOutcomes.push({
         outcome: "FAILED",
         metadata: { errorRetryable: false },
      });
      // Sweep A stalls reading the last fire; sweep B arms and fires the
      // catch-up at 00:21.
      h.anchorStall.next = true;
      const a = h.sweepAt(T0 + 20 * MINUTE);
      await Bun.sleep(1);
      await h.tickAt(T0 + 21 * MINUTE);
      expect(h.started()).toEqual(["00:21"]);
      h.anchorStall.release!();
      await a;
      await h.minutes(T0 + 22 * MINUTE, T0 + HOUR - MINUTE);
      expect(h.started()).toEqual(["00:21"]);
   });

   it("fires nothing from a sweep whose arming was replaced, after a cron edit, while it read a run", async () => {
      const h = harness({ buildMs: 70 * MINUTE });
      await h.minutes(T0, T0 + HOUR + 9 * MINUTE); // 01:00 held behind run-1
      // Sweep A reads run-1 at 01:10, as the run its fire created and then
      // as the run the occurrence is held behind, and stalls in the second.
      h.stall.next = true;
      h.stall.skip = 1;
      const a = h.sweepAt(T0 + HOUR + 10 * MINUTE);
      await Bun.sleep(1);
      // The cron is edited to :30; sweep B re-arms it from now, for 01:30.
      h.cron.value = "30 * * * *";
      await h.tickAt(T0 + HOUR + 11 * MINUTE);
      h.stall.release!();
      await a;
      await h.minutes(T0 + HOUR + 12 * MINUTE, T0 + HOUR + 40 * MINUTE);
      // A's arming, for the old cron and due since 01:00, fired nothing.
      expect(h.started()).toEqual(["00:00", "01:30"]);
   });

   it("keeps the newer arming when the cron was edited while a sweep read the last fire", async () => {
      const h = harness({
         lastFireAt: new Date(T0 - HOUR),
         buildMs: 30_000,
      });
      // Sweep A read the hourly cron and stalls reading the last fire.
      h.anchorStall.next = true;
      const a = h.sweepAt(T0 + 20 * MINUTE);
      await Bun.sleep(1);
      // The cron is edited to :45; sweep B arms it, and its catch-up (23:45
      // was missed) fires at 00:21.
      h.cron.value = "45 * * * *";
      await h.tickAt(T0 + 21 * MINUTE);
      expect(h.started()).toEqual(["00:21"]);
      // A resumes at 00:22, once B's catch-up has finished building.
      h.at(T0 + 22 * MINUTE);
      h.anchorStall.release!();
      await a;
      await h.minutes(T0 + 22 * MINUTE, T0 + 50 * MINUTE);
      expect(h.started()).toEqual(["00:21", "00:45"]);
   });
});

describe("MaterializationScheduler: a due occurrence whose create failed", () => {
   const refused = () => new AdmissionRefusedError("no room now");

   it("stays due after a transient create error and fires on the next sweep past the backoff", async () => {
      const h = harness();
      await h.tickAt(T0);
      h.createFaults.push(refused());
      await h.minutes(T0 + HOUR, T0 + HOUR + 5 * MINUTE);
      expect(h.started()).toEqual(["00:00", "01:01"]);
   });

   it("lengthens the backoff by up to a quarter at random", async () => {
      // 60 s × 1.2475: past the 01:01 sweep, so the try is at 01:02.
      const h = harness({ random: () => 0.99 });
      await h.tickAt(T0);
      h.createFaults.push(refused());
      await h.minutes(T0 + HOUR, T0 + HOUR + 5 * MINUTE);
      expect(h.started()).toEqual(["00:00", "01:02"]);
   });

   it("counts the backoff from when the create failed, not when it began", async () => {
      const h = harness();
      await h.tickAt(T0);
      // The 01:00 create takes until 01:04:50 to fail; its retry is a
      // minute after that, so not at the 01:05 sweep.
      h.createFaults.push(refused());
      h.slowFault.ms = 4 * MINUTE + 50_000;
      await h.tickAt(T0 + HOUR);
      await h.minutes(T0 + HOUR + 5 * MINUTE, T0 + HOUR + 10 * MINUTE);
      expect(h.started()).toEqual(["00:00", "01:06"]);
   });

   it("doubles the backoff with each failure in a row", async () => {
      const h = harness();
      await h.tickAt(T0);
      h.createFaults.push(refused(), refused(), refused());
      await h.minutes(T0 + HOUR, T0 + HOUR + 10 * MINUTE);
      // Failed at 01:00, 01:01 and 01:03; the next try, at 01:07, fires.
      expect(h.started()).toEqual(["00:00", "01:07"]);
   });

   it("starts the backoff afresh when its dispatch comes only after the next instant", async () => {
      const h = harness();
      await h.tickAt(T0);
      h.createFaults.push(refused(), refused());
      // 01:00 fails, with its retry due at 01:01, but no sweep runs again
      // until 02:05, which fails too: 02:00's first failure, retried in 1
      // minute, not 01:00's second, in 2.
      await h.tickAt(T0 + HOUR);
      await h.minutes(T0 + 2 * HOUR + 5 * MINUTE, T0 + 2 * HOUR + 10 * MINUTE);
      expect(h.started()).toEqual(["00:00", "02:06"]);
   });

   it("gives the occurrence to the next instant once the backoff would reach it", async () => {
      const h = harness();
      await h.tickAt(T0);
      for (let i = 0; i < 8; i++) h.createFaults.push(refused());
      await h.minutes(T0 + HOUR, T0 + 2 * HOUR - MINUTE);
      // 01:00, 01:01, 01:03, 01:07, 01:15, 01:31 fail; a 64-minute wait
      // would pass 02:00, so it waits for 02:00 instead.
      expect(h.started()).toEqual(["00:00"]);
      expect(h.createFaults).toHaveLength(2);
      h.createFaults.length = 0;
      await h.tickAt(T0 + 2 * HOUR);
      expect(h.started()).toEqual(["00:00", "02:00"]);
   });

   it("does not retry a create error that does not clear on its own", async () => {
      const h = harness();
      await h.tickAt(T0);
      h.createFaults.push(new BadRequestError("the model does not compile"));
      await h.minutes(T0 + HOUR, T0 + 2 * HOUR - MINUTE);
      expect(h.started()).toEqual(["00:00"]);
   });

   it("reads the last fire again on the next sweep when the read fails, keeping the catch-up", async () => {
      // Down over 01:00: the restart's first sweep cannot read the last fire.
      const h = harness({ lastFireAt: new Date(T0) });
      h.anchorFaults.remaining = 1;
      await h.tickAt(T0 + HOUR + 20 * MINUTE);
      expect(h.started()).toEqual([]);
      await h.tickAt(T0 + HOUR + 21 * MINUTE);
      expect(h.started()).toEqual(["01:21"]);
   });

   it("counts failed reads of the last fire afresh once the package has left the sweep", async () => {
      const h = harness({ lastFireAt: new Date(T0) });
      h.anchorFaults.remaining = 3;
      await h.minutes(T0 + HOUR + 20 * MINUTE, T0 + HOUR + 21 * MINUTE);
      // Unloaded, then loaded again: its third failed read is its first.
      h.loaded.value = false;
      await h.tickAt(T0 + HOUR + 22 * MINUTE);
      h.loaded.value = true;
      await h.minutes(T0 + HOUR + 23 * MINUTE, T0 + HOUR + 24 * MINUTE);
      expect(h.started()).toEqual(["01:24"]);
   });

   it("arms from now after three failed reads of the last fire", async () => {
      const h = harness({ lastFireAt: new Date(T0) });
      h.anchorFaults.remaining = 3;
      await h.minutes(T0 + HOUR + 20 * MINUTE, T0 + 2 * HOUR - MINUTE);
      expect(h.started()).toEqual([]);
      await h.tickAt(T0 + 2 * HOUR);
      expect(h.started()).toEqual(["02:00"]);
   });
});

describe("MaterializationScheduler: a scheduled run that failed", () => {
   const retryable = {
      outcome: "FAILED" as const,
      metadata: { errorRetryable: true },
   };

   it("fires the occurrence once more after a retryable failure, and only once", async () => {
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      try {
         const h = harness();
         h.plannedOutcomes.push(retryable, retryable);
         await h.minutes(T0, T0 + HOUR);
         // 00:00 fails at 00:10; its retry fires at 00:12 and fails at
         // 00:22, retryable again, but an occurrence is retried once.
         expect(h.started()).toEqual(["00:00", "00:12", "01:00"]);
         const fired = (info.mock.calls as unknown as [string, object][])
            .filter(([m]) => m === "materialization.schedule.fired")
            .map(([, fields]) => fields);
         expect(fired[1]).toMatchObject({ retryOf: "run-1" });
         expect(fired[2]).not.toHaveProperty("retryOf");
      } finally {
         info.mockRestore();
      }
   });

   it("arms no second retry from a sweep whose read of the failed run returns after the retry fired", async () => {
      const h = harness({ buildMs: 5 * MINUTE });
      h.plannedOutcomes.push(retryable, retryable, retryable);
      await h.minutes(T0, T0 + 4 * MINUTE);
      // Sweep A reads run-1, failed at 00:05, and stalls there.
      h.stall.next = true;
      const a = h.sweepAt(T0 + 5 * MINUTE);
      await Bun.sleep(1);
      // Other sweeps read it too and fire its retry at 00:08.
      await h.minutes(T0 + 6 * MINUTE, T0 + 11 * MINUTE);
      expect(h.started()).toEqual(["00:00", "00:08"]);
      h.stall.release!();
      await a;
      await h.minutes(T0 + 12 * MINUTE, T0 + HOUR - MINUTE);
      expect(h.started()).toEqual(["00:00", "00:08"]);
   });

   it("lets a run that covers a pending retry consume it: the next instant keeps its own retry", async () => {
      const h = harness();
      h.plannedOutcomes.push(retryable, retryable, retryable);
      // 00:00 fails at 00:10; its retry is due at 00:12, when a manual run
      // of the whole package begins and covers it.
      await h.minutes(T0, T0 + 11 * MINUTE);
      h.at(T0 + 12 * MINUTE);
      h.startRun("on_demand", 8 * MINUTE);
      await h.minutes(T0 + 12 * MINUTE, T0 + HOUR + 20 * MINUTE);
      // 01:00 fails at 01:10 and is retried, as its own occurrence.
      expect(h.started()).toEqual(["00:00", "01:00", "01:12"]);
   });

   it("fires the next instant as its own, with its own retry, when the retry's dispatch comes only after it", async () => {
      const h = harness();
      h.plannedOutcomes.push(retryable, retryable, retryable);
      // 00:00 fails at 00:10, and its retry is due at 00:12, but no sweep
      // runs again until 01:05.
      await h.minutes(T0, T0 + 10 * MINUTE);
      await h.minutes(T0 + HOUR + 5 * MINUTE, T0 + HOUR + 30 * MINUTE);
      // The 01:05 fire is 01:00's, not 00:00's retry: when it fails at 01:15
      // it is retried at 01:17.
      expect(h.started()).toEqual(["00:00", "01:05", "01:17"]);
   });

   it("does not retry a run whose failure a retry would not help", async () => {
      const h = harness();
      h.plannedOutcomes.push({
         outcome: "FAILED",
         metadata: { errorRetryable: false },
      });
      await h.minutes(T0, T0 + HOUR);
      expect(h.started()).toEqual(["00:00", "01:00"]);
   });

   it("leaves the retry to the next instant when it is close", async () => {
      // A 57-minute build fails at 00:57: a retry at 00:59 leaves no time
      // before 01:00, which is the retry.
      const h = harness({ buildMs: 57 * MINUTE });
      h.plannedOutcomes.push(retryable);
      await h.minutes(T0, T0 + HOUR);
      expect(h.started()).toEqual(["00:00", "01:00"]);
   });
});

describe("MaterializationScheduler: a fire refused because a host owns the package", () => {
   it("logs host_owned, not run_active, warns once, and asks again each instant", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const h = harness();
         const hostOwned = () =>
            new MaterializationConflictError(
               "bound to a host manifest",
               undefined,
               false,
            );
         h.createFaults.push(hostOwned(), hostOwned());
         await h.minutes(T0, T0 + HOUR + 30 * MINUTE);
         const skipped = (warn.mock.calls as unknown as [string, object][])
            .filter(([m]) => m === "materialization.schedule.skipped")
            .map(([, fields]) => fields);
         expect(skipped).toEqual([
            {
               reason: "host_owned",
               environmentName: "e",
               packageName: "p",
               versionId: undefined,
            },
         ]);
         // Not retried within the hour; 01:00 asked again and was refused.
         expect(h.createFaults).toHaveLength(0);
         expect(h.started()).toEqual([]);
         // Once the binding is cleared, the next instant fires.
         await h.tickAt(T0 + 2 * HOUR);
         expect(h.started()).toEqual(["02:00"]);
      } finally {
         warn.mockRestore();
      }
   });
});
