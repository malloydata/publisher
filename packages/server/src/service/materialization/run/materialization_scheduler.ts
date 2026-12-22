// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The standalone materialization scheduler ({@link MaterializationScheduler}):
 * fires each loaded package's declared `materialization.schedule` cron as an
 * auto-run through the materialization service, for a Publisher with no
 * control plane. Constructed by main_server.ts only when the local scheduler
 * is configured; exported through index.ts.
 *
 * Arming state is in memory, re-anchored after a restart from the newest
 * recorded scheduler fire. Counts each fire, and logs each step as a
 * `materialization.schedule.*` event (`started`, `fired`, `skipped` with its
 * `reason`, `failed`, `retry_due`, `sweep_failed` with its `stage`,
 * `armed_from_now`, `stuck` and `unstuck`, `failing` and `recovered`), and
 * counts the schedules in each state as `publisher_materialization_schedules`
 * and each fire by its outcome as `publisher_materialization_scheduled_fires_total`.
 *
 * Bounded: the runs its fires hold in flight are capped
 * (`materialization.schedulerMaxRuns`). A schedule one run holds through two
 * of its instants is reported stuck, never stopped; one whose fires keep
 * failing is reported failing, never disarmed.
 *
 * An occurrence is never lost: one that comes due while a run holds its
 * slot stays due, held behind that run, and fires once when the run settles;
 * one whose create failed in a way that clears on its own stays due and is
 * tried again with a backoff, until the next instant takes it over; and a
 * run it fired that fails in a way a retry could help is fired once more
 * before the next instant ({@link RUN_RETRY_DELAY_MS}).
 */

import type { components } from "../../../api";
import { errorCodeOf } from "../../../error_code";
import type { MaterializationSchedulerConfig } from "../../../config";
import {
   EnvironmentNotFoundError,
   errorRetry,
   MaterializationConflictError,
   MaterializationNotFoundError,
   PackageNotFoundError,
} from "../../../errors";
import { logger } from "../../../logger";
import {
   observeSchedules,
   recordScheduledFire,
   recordSchedulerFireSkipped,
} from "./run_telemetry";
import { CronEvaluator } from "./cron_evaluator";
import type { MaterializationEnvironment, MaterializationHost } from "../host";
import type { MaterializationService } from "./materialization_service";
import { VersionRef } from "../../core/identity";
import {
   RUN_INTERRUPTED_CODE,
   type Version,
} from "../../../storage/DatabaseInterface";
import { scheduledVersions, scopeOf } from "./schedule_eligibility";
import { locks } from "../../locks";
import { isActiveRun } from "../domain/types";

/** A schedule as the package resource reports it (`materializationSchedule`). */
export type ScheduleView =
   components["schemas"]["PackageMaterializationSchedule"];

/** The scheduler as `/status` reports it (`materializationScheduler`). */
export type SchedulerView =
   components["schemas"]["MaterializationSchedulerStatus"];

/**
 * Why a schedule a package declares is not armed, as the sweep finds it.
 * `scheduler_off` is the package resource's own: with no scheduler nothing
 * sweeps. `not_latest` (a version a package-scoped schedule does not fire
 * for) is recorded so the version's resource reads what the sweep chose,
 * but is not counted `disarmed`: it is not a schedule of its own.
 */
type DisarmedReason = Exclude<
   NonNullable<ScheduleView["reason"]>,
   "at_capacity" | "scheduler_off"
>;

/** A schedule a package declares that the sweep does not arm, and why. */
interface Disarmed {
   disarmed: DisarmedReason;
   /** Its cron, when it could be read. */
   cron: string | null;
}

/**
 * Per-schedule arming state, keyed by `${environmentName}::${packageName}`,
 * or `${environmentName}::${packageName}@${versionId}` for a published
 * version.
 */
interface ScheduleState {
   /** What it fires. */
   target: ScheduleTarget;
   /** The cron the state was armed from; a change re-arms `nextFireAtMs`. */
   schedule: string;
   /** Epoch ms of the next due fire (`cron.nextAfter`, strictly future when armed). */
   nextFireAtMs: number;
   /**
    * A published version's package-scoped schedule, armed because the
    * version is its package's `latest`: a move of `latest` re-arms it.
    */
   followsLatest?: boolean;
   /** Its package (`${environmentName}::${packageName}`), when it follows `latest`. */
   packageKey?: string;
   /**
    * The run that held the slot when the due occurrence fired: the
    * occurrence stays due (`nextFireAtMs` does not move) until that run
    * settles, then fires once. `dueAtMs` is the occurrence it holds.
    */
   heldBy?: { runId: string; dueAtMs: number };
   /**
    * After a create that failed in a way that clears on its own: the due
    * occurrence is tried again no earlier than `retryAtMs`, and `failures`
    * creates in a row have failed so (see {@link CREATE_RETRY_BASE_MS}).
    * `beforeMs` is the cron instant the backoff runs up to: a dispatch at or
    * past it fires that instant afresh.
    */
   createRetry?: { retryAtMs: number; failures: number; beforeMs: number };
   /**
    * The run this schedule's last fire created, read on each sweep until it
    * settles; `retried` when that fire was already the occurrence's retry.
    */
   watching?: { runId: string; retried: boolean };
   /** The failed run the next fire retries, when it is a retry. */
   retryOf?: string;
   /**
    * The cron instant the retry was brought forward from: a dispatch at or
    * past it fires that instant, not the retry.
    */
   retryBeforeMs?: number;
   /**
    * Its last fire was refused because a host owns the package or version:
    * the next refusal in a row is logged at debug, not warned again.
    */
   hostOwned?: boolean;
   /**
    * Due, and held back because the scheduler's runs in flight are at
    * `materialization.schedulerMaxRuns`: since when, and whether it has
    * been warned that it waited past one sweep interval. The first hold is
    * logged at info, that one wait at warn, the rest at debug. Cleared
    * when it fires.
    */
   capped?: { sinceMs: number; warned: boolean };
   /**
    * The run that has held the slot through two of the cron's instants and
    * has not settled ({@link STUCK_INSTANTS}): when the schedule became
    * stuck, and when the run began. Reported, never stopped; cleared when
    * the run settles or is gone.
    */
   stuck?: { runId: string; sinceMs: number; runStartedAtMs: number };
   /**
    * Its fires that failed in a row: a run it fired that ended FAILED (a
    * timed-out run included, an interrupted one not), or a create refused for a reason that does not clear. A
    * committed run resets it. The schedule keeps firing on its cron
    * whatever the streak ({@link FAILURE_STREAK_WARN}).
    */
   failureStreak?: { count: number; lastRunId?: string; code?: string };
   /**
    * Its last fire: when, the run it created or was held by, and how it
    * ended. After a restart, the newest recorded fire it armed from, with
    * no run or outcome.
    */
   lastFire?: {
      atMs: number;
      runId?: string;
      outcome?: ScheduleView["lastOutcome"];
   };
}

/** A schedule's package, and its published version when it has one. */
export interface ScheduleTarget {
   environmentName: string;
   packageName: string;
   versionId?: string;
}

/** What a schedule's state reports, for the server's status. */
export interface ScheduleStatus extends ScheduleTarget {
   /** Its stuck run, and how long that run has run. */
   stuck?: { runId: string; since: Date; runningForMs: number };
   /**
    * Its fires that failed in a row, with the last failed run and its
    * error code when known; absent when its last fire did not fail.
    */
   failureStreak?: { count: number; lastRunId?: string; code?: string };
}

/**
 * A due schedule, found by a sweep and fired once every due schedule is
 * known, most overdue first.
 */
interface DueFire {
   /** The occurrence it fires: the earlier, the sooner it fires. */
   dueAtMs: number;
   fire: () => Promise<void>;
}

/**
 * Whether a run built everything a scheduled fire builds: all the package's
 * sources (no `sourceNames`), into its own tables (not a host's instructed
 * run). Only such a run can stand in for a fire.
 */
function buildsWholePackage(run: {
   metadata: Record<string, unknown> | null;
   mode: string | null;
}): boolean {
   const sourceNames = run.metadata?.sourceNames;
   return (
      !(Array.isArray(sourceNames) && sourceNames.length > 0) &&
      run.mode !== "orchestrated"
   );
}

/** How a fire ended, for the caller that moves the schedule on. */
type FireOutcome =
   /** A run was created. */
   | { kind: "fired"; runId: string }
   /** A run holds the slot: the occurrence waits for it to settle. */
   | { kind: "held"; runId: string }
   /** The create failed in a way that clears on its own: try it again. */
   | { kind: "transient" }
   /** Refused or failed: the occurrence passes to the next instant. */
   | { kind: "failed"; code?: string }
   /**
    * Refused because a host owns the package or version: the occurrence
    * passes to the next instant, which asks again, since the binding can
    * be cleared.
    */
   | { kind: "host_owned" };

/**
 * Most packages one tick fires, a stampede guard: a burst of due packages
 * fires over several ticks, and a capped package fires on a later one.
 */
const MAX_FIRES_PER_TICK = 10;

/**
 * The first wait before a due occurrence whose create failed transiently is
 * tried again. Each further failure in a row doubles it (1, 2, 4 … minutes),
 * and a wait that would reach the cron's next instant is not taken: that
 * instant's fire takes the occurrence over.
 */
const CREATE_RETRY_BASE_MS = 60_000;

/**
 * Each retry wait is lengthened by up to this fraction of itself, at random,
 * so schedules that failed together (the losers of one exhausted pool) do
 * not all try again in the same sweep.
 */
const RETRY_JITTER = 0.25;

/**
 * How long after a scheduled run fails retryably (its record's
 * `errorRetryable`) its occurrence is fired once more. The retry is fired
 * only when it leaves at least this long again before the cron's next
 * instant; otherwise that instant is the retry. One retry per occurrence, so
 * a run that keeps failing costs at most two builds per instant.
 */
export const RUN_RETRY_DELAY_MS = 2 * 60_000;

/**
 * How many sweeps in a row may fail to read a schedule's last fire before it
 * arms from now, giving up the catch-up of a fire missed while it was down.
 */
const ANCHOR_READ_ATTEMPTS = 3;

/**
 * How many of a schedule's cron instants one run may hold its slot through,
 * the one it was held at included, before the schedule is reported stuck.
 */
const STUCK_INSTANTS = 2;

/**
 * How many fires of one schedule in a row fail before it is reported
 * failing: warned once, and counted on the gauge, until a run commits.
 */
const FAILURE_STREAK_WARN = 3;

/**
 * Standalone materialization scheduler: fires a loaded package's
 * `materialization.schedule` cron so a publisher with no control plane can
 * rebuild on a cadence.
 *
 * **Orchestration safety (two independent guards):**
 *   1. Disabled by default: only constructed when
 *      {@link getMaterializationSchedulerConfig} returns non-null
 *      (`PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED`), which an orchestrated
 *      deployment never sets.
 *   2. A package with a `manifestLocation` (control-plane-driven) is skipped;
 *      the control plane already fires it.
 *
 * **Both guards are load-bearing; never collapse them to the `manifestLocation`
 * check.** A control-plane-loaded package that is *serving live* has
 * `manifestLocation === null`, so only Guard 1 keeps the scheduler off there.
 *
 * Sweeps **already-loaded** unversioned packages (never forces their load) and
 * every published version in service of a versioned package: a version's
 * schedule is read from its publisher.json without loading it, and the version
 * loads (through the memory governor) only when its cron comes due. A
 * package-scoped schedule fires for the package's `latest` only, and a move
 * of `latest` re-arms it ({@link latestMoved}). Archiving a
 * version takes it out of the sweep; unarchiving arms it again. Only packages
 * whose persistence policy is valid fire (the publish rule). Arming state is in
 * memory, re-anchored after a restart from the newest recorded `scheduler` fire
 * (see {@link arm}).
 */
export class MaterializationScheduler {
   private timer: ReturnType<typeof setInterval> | null = null;
   /**
    * Set by {@link stop}: a sweep already past its awaits must not fire once
    * the scheduler is stopped (a shutdown has begun).
    */
   private stopped = false;
   private readonly cron: CronEvaluator;
   private readonly state = new Map<string, ScheduleState>();
   /** Per schedule key, the sweeps in a row that failed to read its anchor. */
   private readonly anchorReadFailures = new Map<string, number>();
   /**
    * The schedules the last sweeps found declared and not armed, by
    * schedule key, with why. Pruned like {@link state}.
    */
   private readonly disarmed = new Map<
      string,
      { target: ScheduleTarget; cron: string | null; reason: DisarmedReason }
   >();
   private readonly maxFiresPerTick: number;
   /**
    * Fires running now, by schedule key, with when each began and how many
    * times its schedule came due again meanwhile: a schedule whose fire has
    * not returned is skipped, not fired again (see sweepOne).
    */
   private readonly firing = new Map<
      string,
      { startedAtMs: number; skipped: number }
   >();
   /**
    * Per package (`${environmentName}::${packageName}`), the number of the
    * last move of its `latest` {@link latestMoved} heard, from
    * {@link movesHeard}: a sweep that read `latest` before a move (it holds
    * a lower number) fires none of its package-scoped schedules. Cleared
    * once no sweep is running, since only a running sweep compares.
    */
   private readonly latestMoves = new Map<string, number>();
   /** Every move of `latest` heard, numbered from 1. */
   private movesHeard = 0;
   /** Sweeps running now: they can overlap (see {@link tick}). */
   private sweepsRunning = 0;
   /**
    * The runs this scheduler's fires created that have not been seen to
    * settle, by run id, with their package: what
    * `materialization.schedulerMaxRuns` counts, beside the fires still
    * creating theirs. Read again at the start of each sweep.
    */
   private readonly inFlight = new Map<
      string,
      { environmentName: string; packageName: string }
   >();

   constructor(
      private readonly host: Pick<MaterializationHost, "getLoadedEnvironments">,
      private readonly materializationService: MaterializationService,
      private readonly config: MaterializationSchedulerConfig,
      cron?: CronEvaluator,
      /** The retry jitter's source, in [0, 1); fixed by a test. */
      private readonly random: () => number = Math.random,
      /** The clock a fire's duration is read from; a test's own. */
      private readonly clock: () => number = Date.now,
   ) {
      this.cron = cron ?? new CronEvaluator();
      this.maxFiresPerTick = config.maxFiresPerTick ?? MAX_FIRES_PER_TICK;
   }

   /** `ms`, lengthened by up to {@link RETRY_JITTER} of itself at random. */
   private jittered(ms: number): number {
      return Math.round(ms * (1 + RETRY_JITTER * this.random()));
   }

   /** Begin the periodic sweep. Idempotent; the interval is `unref`'d. */
   public start(): void {
      this.stopped = false;
      if (this.timer !== null) return;
      // A timer is an adapter: each tick starts holding nothing.
      this.timer = setInterval(() => {
         locks.detach(() => this.tick());
      }, this.config.tickIntervalMs);
      (
         this.timer as ReturnType<typeof setInterval> & { unref?: () => void }
      ).unref?.();
      observeSchedules(() => this.schedulerStatus().schedules!);
      logger.info("materialization.schedule.started", {
         intervalMs: this.config.tickIntervalMs,
      });
   }

   /**
    * A package's `latest` moved (a `PUT …/latest`, or a publish that
    * promoted its version): re-arm its package-scoped schedule. The arming
    * of the version it moved from is dropped, and a sweep that read
    * `latest` before the move fires none of the package's package-scoped
    * schedules; the next sweep arms the new `latest`, from its own last
    * scheduled fire. In memory only: a restart's first sweep reads `latest`
    * afresh.
    */
   public latestMoved(environmentName: string, packageName: string): void {
      const pkgKey = `${environmentName}::${packageName}`;
      this.latestMoves.set(pkgKey, ++this.movesHeard);
      for (const [key, armed] of this.state) {
         if (armed.followsLatest && armed.packageKey === pkgKey) {
            this.state.delete(key);
         }
      }
      // Which version is not `latest` is no longer known: until the next
      // sweep, a version's resource reads its own package's view.
      for (const [key, { target, reason }] of this.disarmed) {
         if (
            reason === "not_latest" &&
            target.environmentName === environmentName &&
            target.packageName === packageName
         ) {
            this.disarmed.delete(key);
         }
      }
   }

   /** Stop the periodic sweep. Idempotent. */
   public stop(): void {
      this.stopped = true;
      if (this.timer !== null) {
         clearInterval(this.timer);
         this.timer = null;
      }
   }

   public schedules(nowMs: number = Date.now()): ScheduleStatus[] {
      return [...this.state.values()].map((armed) => ({
         ...armed.target,
         ...(armed.failureStreak
            ? { failureStreak: { ...armed.failureStreak } }
            : {}),
         ...(armed.stuck
            ? {
                 stuck: {
                    runId: armed.stuck.runId,
                    since: new Date(armed.stuck.sinceMs),
                    runningForMs: nowMs - armed.stuck.runStartedAtMs,
                 },
              }
            : {}),
      }));
   }

   /**
    * Where the scheduler holds one package's or version's schedule, for its
    * package resource. `cron` is the schedule the package declares, reported
    * as armed with no `nextFireAt` until a sweep arms it.
    */
   public scheduleStatus(
      target: ScheduleTarget,
      cron: string,
      nowMs: number = this.clock(),
   ): ScheduleView {
      const recorded = this.recordedSchedule(target, cron, nowMs);
      if (recorded) return recorded;
      if (!this.cron.isValid(cron)) {
         return {
            cron,
            state: "disarmed",
            reason: "invalid_cron",
            failureStreak: 0,
         };
      }
      return { cron, state: "armed", failureStreak: 0 };
   }

   /**
    * What the last sweep recorded for one package's or version's schedule,
    * armed or disarmed; undefined when no sweep has reached it.
    */
   public recordedSchedule(
      target: ScheduleTarget,
      cron: string,
      nowMs: number = this.clock(),
   ): ScheduleView | undefined {
      const key = scheduleKey(target);
      const armed = this.state.get(key);
      if (armed) return describeArmed(armed, nowMs);
      const disarmed = this.disarmed.get(key);
      if (!disarmed) return undefined;
      return {
         cron: disarmed.cron ?? cron,
         state: "disarmed",
         reason: disarmed.reason,
         failureStreak: 0,
      };
   }

   /** The scheduler, for `/status`: its bounds, and its schedules by state. */
   public schedulerStatus(nowMs: number = this.clock()): SchedulerView {
      const schedules = {
         armed: 0,
         due: 0,
         held: 0,
         stuck: 0,
         disarmed: 0,
         failing: 0,
      };
      for (const { reason } of this.disarmed.values()) {
         if (reason !== "not_latest") schedules.disarmed++;
      }
      for (const armed of this.state.values()) {
         schedules[scheduleStateOf(armed, nowMs)]++;
         if ((armed.failureStreak?.count ?? 0) >= FAILURE_STREAK_WARN) {
            schedules.failing++;
         }
      }
      return {
         enabled: true,
         intervalMs: this.config.tickIntervalMs,
         maxRuns: this.config.maxRuns ?? 0,
         inFlight: this.inFlight.size + this.firing.size,
         schedules,
      };
   }

   /**
    * One sweep: arm newly-seen schedules, fire due ones (capped per tick), and
    * prune state for packages no longer loaded/scheduled. Exposed so tests can
    * drive it synchronously. Never throws — per-package errors are isolated.
    *
    * A sweep can outlast the interval (a version due to fire compiles first,
    * and up to `maxFiresPerTick` fire in turn), so the next tick can start
    * beside it. A schedule's next fire time moves only once its fire returns,
    * so each schedule is guarded on its own: one still firing is skipped and
    * counted (sweepOne), never fired twice, and a fire that never returns
    * stalls only its own schedule.
    */
   public async tick(nowMs: number = Date.now()): Promise<void> {
      this.sweepsRunning++;
      try {
         await this.sweepAll(nowMs);
      } finally {
         // No sweep holds a read of `latest` to compare a move against.
         if (--this.sweepsRunning === 0) this.latestMoves.clear();
      }
   }

   /** {@link tick}'s sweep. */
   private async sweepAll(nowMs: number): Promise<void> {
      const seen = new Set<string>();
      const sweep = { fired: 0 };
      const due: DueFire[] = [];
      await this.readInFlight();

      // Each step checks `stopped`: once a shutdown begins, the sweep reads
      // no more of a store that is closing.
      for (const env of this.host.getLoadedEnvironments()) {
         if (this.stopped) return;
         const environmentName = env.getEnvironmentName();
         for (const pkg of env.getLoadedPackages()) {
            if (this.stopped) return;
            const packageName = pkg.getPackageName();
            const fire = await this.sweepOne(
               { environmentName, packageName },
               () => this.schedulableCron(pkg),
               seen,
               sweep,
               nowMs,
            );
            if (fire) due.push(fire);
         }
         if (this.stopped) return;
         const versions = env.getVersionService();
         if (!versions) continue;
         let active: Version[];
         try {
            active = await versions.activeVersions();
         } catch (err) {
            logger.warn("materialization.schedule.sweep_failed", {
               stage: "list_versions",
               environmentName,
               code: errorCodeOf(err),
            });
            continue;
         }
         // Read after the moves heard so far: a move after this read
         // stops the sweep firing what it chose from it.
         const moves = new Map<string, number>();
         const latest = new Map<string, string | null | undefined>();
         for (const packageName of new Set(active.map((v) => v.packageName))) {
            const pkgKey = `${environmentName}::${packageName}`;
            moves.set(pkgKey, this.movesHeard);
            latest.set(
               packageName,
               await versions.latestOf(packageName).catch((err: unknown) => {
                  // Unknown: the newest active version, as before any
                  // `latest`; a run of another version refuses itself.
                  logger.warn("materialization.schedule.sweep_failed", {
                     stage: "read_latest",
                     environmentName,
                     packageName,
                     code: errorCodeOf(err),
                  });
                  return undefined;
               }),
            );
         }
         const chosen = scheduledVersions(active, (name) => latest.get(name));
         for (const version of active) {
            if (this.stopped) return;
            const pkgKey = `${environmentName}::${version.packageName}`;
            const choice = { followsLatest: false };
            const fire = await this.sweepOne(
               {
                  environmentName,
                  packageName: version.packageName,
                  versionId: version.versionId,
               },
               () =>
                  this.versionCron(
                     env,
                     version,
                     chosen.get(version.packageName) === version,
                     choice,
                  ),
               seen,
               sweep,
               nowMs,
               {
                  followsLatest: () => choice.followsLatest,
                  stillChosen: () =>
                     (this.latestMoves.get(pkgKey) ?? 0) <=
                     (moves.get(pkgKey) ?? 0),
               },
            );
            if (fire) due.push(fire);
         }
      }

      // Most overdue first: when the cap on runs in flight holds some
      // back, the ones that have waited longest go first as runs settle.
      // A stable sort, so equal occurrences fire in sweep order.
      due.sort((a, b) => a.dueAtMs - b.dueAtMs);
      for (const { fire } of due) {
         if (this.stopped) return;
         await fire();
      }

      for (const key of [...this.state.keys()]) {
         if (!seen.has(key)) this.state.delete(key);
      }
      for (const key of [...this.disarmed.keys()]) {
         if (!seen.has(key)) this.disarmed.delete(key);
      }
      // A schedule that left the sweep starts its count afresh if it comes
      // back, so its catch-up is not given up early. A read still in flight
      // for it may count once more; the next sweep's prune drops that too.
      for (const key of [...this.anchorReadFailures.keys()]) {
         if (!seen.has(key)) this.anchorReadFailures.delete(key);
      }
   }

   /**
    * Arm one schedule (a package's, or a published version's), and return
    * its fire when it is due. Never throws: a failure is logged and the
    * sweep goes on.
    */
   private async sweepOne(
      target: {
         environmentName: string;
         packageName: string;
         versionId?: string;
      },
      /** Its cron; null when it declares none, or is not swept here. */
      cronOf: () =>
         | string
         | Disarmed
         | null
         | Promise<string | Disarmed | null>,
      seen: Set<string>,
      sweep: { fired: number },
      nowMs: number,
      /**
       * A published version's: whether its schedule is the package-scoped
       * one, armed for `latest`, and whether `latest` is still what the
       * sweep read.
       */
      latest?: { followsLatest(): boolean; stillChosen(): boolean },
   ): Promise<DueFire | undefined> {
      if (this.stopped) return;
      const { environmentName, packageName, versionId } = target;
      const key = scheduleKey(target);
      try {
         const schedule = await cronOf();
         // A stop() while the schedule was read (a version's manifest)
         // arms nothing: arming reads the store.
         if (this.stopped) return;
         // A sweep that read `latest` before a move records nothing it
         // chose from that read, and leaves what a newer sweep recorded.
         if (
            latest !== undefined &&
            !latest.stillChosen() &&
            (typeof schedule === "string"
               ? latest.followsLatest()
               : schedule?.disarmed === "not_latest")
         ) {
            seen.add(key);
            return;
         }
         if (typeof schedule !== "string") {
            // Not a standalone-schedulable package (no cron, or disarmed:
            // host-owned, an invalid policy or cron) — drop any stale
            // arming state, and keep why it is disarmed.
            this.state.delete(key);
            this.anchorReadFailures.delete(key);
            if (schedule === null) {
               this.disarmed.delete(key);
               return;
            }
            seen.add(key);
            this.disarmed.set(key, {
               target: { ...target },
               cron: schedule.cron,
               reason: schedule.disarmed,
            });
            return;
         }
         seen.add(key);
         this.disarmed.delete(key);

         // A move of `latest` during the arming's read: what this sweep
         // chose is no longer `latest`, so it arms nothing, and a newer
         // sweep's arming stands.
         const overtaken = () =>
            latest !== undefined &&
            latest.followsLatest() &&
            !latest.stillChosen();
         const armed = await this.arm(
            environmentName,
            packageName,
            key,
            schedule,
            nowMs,
            versionId,
            overtaken,
            latest?.followsLatest() ?? false,
         );
         if (overtaken()) return;
         // Its last fire could not be read: arm on a later sweep.
         if (armed === null) return;
         if (latest?.followsLatest()) {
            armed.followsLatest = true;
            armed.packageKey = `${environmentName}::${packageName}`;
         }
         // The run its last fire created: a retryable failure brings the
         // occurrence's retry forward.
         if (armed.watching) await this.watchRun(target, armed, nowMs);
         // Sweeps overlap: one that re-armed this schedule meanwhile (its
         // cron was edited) owns it now, and this sweep's arming is stale.
         if (this.stopped || this.state.get(key) !== armed) return;
         // Held behind a run: still due, and it waits for that run.
         if (
            armed.heldBy &&
            !(await this.heldRunSettled(target, armed, nowMs))
         ) {
            return;
         }
         if (this.stopped || this.state.get(key) !== armed) return;
         if (nowMs < armed.nextFireAtMs) return; // not due yet
         // A retry, or a create backoff, belongs to the occurrence before
         // the instant it was armed against. A dispatch that only comes at
         // or past that instant (a stalled or capped sweep) fires the
         // instant itself, which keeps its own one retry and starts its
         // backoff afresh.
         if (
            armed.retryBeforeMs !== undefined &&
            nowMs >= armed.retryBeforeMs
         ) {
            delete armed.retryOf;
            delete armed.retryBeforeMs;
         }
         if (armed.createRetry && nowMs >= armed.createRetry.beforeMs) {
            delete armed.createRetry;
         }
         if (!isDue(armed, nowMs)) return;
         return {
            dueAtMs: armed.nextFireAtMs,
            fire: () =>
               this.fireDue(target, key, armed, schedule, sweep, nowMs, latest),
         };
      } catch (err) {
         logger.warn("materialization.schedule.sweep_failed", {
            stage: "package",
            environmentName,
            packageName,
            versionId,
            code: errorCodeOf(err),
         });
         return undefined;
      }
   }

   /**
    * Fire one due schedule, unless a fire since the sweep found it due has
    * moved it on, a cap holds it back, or `latest` moved. Never throws.
    */
   private async fireDue(
      target: {
         environmentName: string;
         packageName: string;
         versionId?: string;
      },
      key: string,
      armed: ScheduleState,
      schedule: string,
      sweep: { fired: number },
      nowMs: number,
      latest?: { followsLatest(): boolean; stillChosen(): boolean },
   ): Promise<void> {
      const { environmentName, packageName, versionId } = target;
      try {
         // Due when the sweep found it; another sweep, or a dropped
         // arming, may have moved it on since.
         if (this.state.get(key) !== armed || !isDue(armed, nowMs)) return;
         if (sweep.fired >= this.maxFiresPerTick) {
            // Stampede guard: leave it due; it fires on a later tick.
            return;
         }
         // A sweep that resumed after stop() fires nothing.
         if (this.stopped) return;
         // `latest` moved since the sweep read it: this version may no
         // longer be the one a package-scoped run builds, and the move
         // dropped its arming. The next sweep arms the new `latest`.
         if (latest?.followsLatest() && !latest.stillChosen()) return;
         // Checked and set with no await between, so two sweeps never both
         // fire one schedule, nor pass the cap together.
         const running = this.firing.get(key);
         if (running) {
            recordSchedulerFireSkipped();
            running.skipped += 1;
            const runningForMs = this.clock() - running.startedAtMs;
            if (running.skipped === 1) {
               // Never cleared by a timeout: the fire may still be running,
               // and a second beside it would build the same thing twice. A
               // fire that never returns therefore stops its own schedule
               // (only), so the first skip says so at warn.
               logger.warn(
                  "MaterializationScheduler: skipped a due schedule; its previous fire is still running. If this repeats, that fire is stuck and this schedule does not fire again until it returns or the server restarts; other schedules are not affected",
                  { environmentName, packageName, versionId, runningForMs },
               );
            } else {
               logger.debug(
                  "MaterializationScheduler: skipped a due schedule; its previous fire is still running",
                  { environmentName, packageName, versionId, runningForMs },
               );
            }
            return;
         }
         if (this.atRunCap()) {
            // Still due: it fires, most overdue first, once a run settles.
            const fields = {
               reason: "at_capacity",
               environmentName,
               packageName,
               versionId,
               maxRuns: this.config.maxRuns,
            };
            const capped = armed.capped;
            if (!capped) {
               armed.capped = { sinceMs: nowMs, warned: false };
               recordScheduledFire("held");
               logger.info("materialization.schedule.skipped", fields);
            } else if (
               !capped.warned &&
               nowMs - capped.sinceMs > this.config.tickIntervalMs
            ) {
               // Waited past a sweep: the runs in flight are slow, or stuck,
               // and this schedule's data is going stale behind them.
               capped.warned = true;
               logger.warn("materialization.schedule.skipped", {
                  ...fields,
                  waitedMs: nowMs - capped.sinceMs,
               });
            } else {
               logger.debug("materialization.schedule.skipped", fields);
            }
            return;
         }
         delete armed.capped;
         const entry = { startedAtMs: this.clock(), skipped: 0 };
         this.firing.set(key, entry);
         const retryOf = armed.retryOf;
         let outcome: FireOutcome;
         try {
            outcome = await this.fire(
               environmentName,
               packageName,
               versionId,
               retryOf,
            );
         } finally {
            this.firing.delete(key);
            if (entry.skipped > 0) {
               logger.warn(
                  "MaterializationScheduler: the fire that caused skipped schedules has finished; it fires again on its cron",
                  {
                     environmentName,
                     packageName,
                     versionId,
                     skippedFires: entry.skipped,
                     ranForMs: this.clock() - entry.startedAtMs,
                  },
               );
            }
         }
         if (outcome.kind === "fired") {
            this.inFlight.set(outcome.runId, { environmentName, packageName });
         }
         sweep.fired++;
         this.settleFire(target, armed, schedule, outcome, {
            nowMs,
            dispatchedAtMs: entry.startedAtMs,
            retryOf,
         });
      } catch (err) {
         logger.warn("materialization.schedule.sweep_failed", {
            stage: "package",
            environmentName,
            packageName,
            versionId,
            code: errorCodeOf(err),
         });
      }
   }

   /**
    * Move a schedule on after its fire: what the occurrence waits for next,
    * by how the fire ended. A create that failed transiently stays due
    * behind a backoff; one held by a run in the slot waits for that run;
    * anything else passes to the next instant, and a run that was created
    * is watched until it settles.
    */
   private settleFire(
      target: {
         environmentName: string;
         packageName: string;
         versionId?: string;
      },
      armed: ScheduleState,
      schedule: string,
      outcome: FireOutcome,
      fire: {
         /** The sweep's time. */
         nowMs: number;
         /** The clock when the fire began, to count how long it took. */
         dispatchedAtMs: number;
         /** The failed run the fire retried, if it was a retry. */
         retryOf: string | undefined;
      },
   ): void {
      const { environmentName, packageName, versionId } = target;
      const { nowMs, dispatchedAtMs, retryOf } = fire;
      armed.lastFire = {
         atMs: nowMs,
         ...("runId" in outcome ? { runId: outcome.runId } : {}),
         outcome: LAST_OUTCOME[outcome.kind],
      };
      const nextInstantMs = this.cron
         .nextAfter(schedule, new Date(nowMs))
         .getTime();
      if (outcome.kind === "transient") {
         // Still due: tried again after a backoff, counted from when the
         // create failed (a create can take minutes: a version load),
         // unless the backoff would reach the next instant after that,
         // which then takes it over.
         const failedAtMs = nowMs + (this.clock() - dispatchedAtMs);
         const beforeMs = this.cron
            .nextAfter(schedule, new Date(failedAtMs))
            .getTime();
         const failures = (armed.createRetry?.failures ?? 0) + 1;
         const retryAtMs =
            failedAtMs +
            this.jittered(CREATE_RETRY_BASE_MS * 2 ** (failures - 1));
         if (retryAtMs < beforeMs) {
            armed.createRetry = { retryAtMs, failures, beforeMs };
            return;
         }
      }
      delete armed.createRetry;
      if (outcome.kind === "held") {
         // The occurrence stays due behind the run that holds the slot,
         // so it is coalesced, never dropped: it fires once that run
         // settles (heldRunSettled), however many instants pass meanwhile.
         armed.heldBy = {
            runId: outcome.runId,
            dueAtMs: armed.nextFireAtMs,
         };
         return;
      }
      // Fired, or failed: a persistent failure retries on the next cron
      // occurrence (cron cadence), never every tick.
      armed.nextFireAtMs = nextInstantMs;
      if (outcome.kind === "failed") {
         this.fireFailed(target, armed, { code: outcome.code });
      }
      delete armed.retryOf;
      delete armed.retryBeforeMs;
      if (outcome.kind === "host_owned") {
         // Warned once, when the refusals begin; each instant asks again.
         const fields = {
            reason: "host_owned",
            environmentName,
            packageName,
            versionId,
         };
         if (armed.hostOwned) {
            logger.debug("materialization.schedule.skipped", fields);
         } else {
            logger.warn("materialization.schedule.skipped", fields);
         }
         armed.hostOwned = true;
         return;
      }
      delete armed.hostOwned;
      if (outcome.kind === "fired") {
         armed.watching = {
            runId: outcome.runId,
            retried: retryOf !== undefined,
         };
      }
   }

   /**
    * Whether the scheduler's runs in flight, with the fires still creating
    * theirs, are at `materialization.schedulerMaxRuns` (`0`: no cap).
    */
   private atRunCap(): boolean {
      const max = this.config.maxRuns ?? 0;
      return max > 0 && this.inFlight.size + this.firing.size >= max;
   }

   /**
    * Forget each run in flight that has settled or is gone. A failed read
    * keeps it counted, to read again on the next sweep. Read with no cap
    * too, so `/status` reports the runs in flight either way.
    */
   private async readInFlight(): Promise<void> {
      for (const [runId, { environmentName, packageName }] of [
         ...this.inFlight,
      ]) {
         if (this.stopped) return;
         try {
            const run = await this.materializationService.getMaterialization(
               environmentName,
               packageName,
               runId,
            );
            if (!isActiveRun(run.status)) this.inFlight.delete(runId);
         } catch (err) {
            // The run, or the environment or package it ran in, is gone:
            // nothing of it is left to count.
            if (
               err instanceof MaterializationNotFoundError ||
               err instanceof EnvironmentNotFoundError ||
               err instanceof PackageNotFoundError
            ) {
               this.inFlight.delete(runId);
               continue;
            }
            logger.warn("materialization.schedule.sweep_failed", {
               stage: "read_run",
               environmentName,
               packageName,
               runId,
               code: errorCodeOf(err),
            });
         }
      }
   }

   /**
    * Read the run this schedule's last fire created. Once it has settled it
    * is no longer watched; if it FAILED and its record says a retry could
    * help (`errorRetryable`), and it was not itself the retry, the
    * occurrence is due again {@link RUN_RETRY_DELAY_MS} from now, when that
    * leaves as long again before the next instant. A failed read is tried
    * again on the next sweep.
    */
   private async watchRun(
      target: {
         environmentName: string;
         packageName: string;
         versionId?: string;
      },
      armed: ScheduleState,
      nowMs: number,
   ): Promise<void> {
      const watching = armed.watching!;
      const { environmentName, packageName, versionId } = target;
      let run;
      try {
         run = await this.materializationService.getMaterialization(
            environmentName,
            packageName,
            watching.runId,
         );
      } catch (err) {
         if (armed.watching !== watching) return;
         if (err instanceof MaterializationNotFoundError) {
            this.unstuck(target, armed, nowMs);
            delete armed.watching;
            return;
         }
         logger.warn("materialization.schedule.sweep_failed", {
            stage: "read_run",
            environmentName,
            packageName,
            versionId,
            code: errorCodeOf(err),
         });
         return;
      }
      // Sweeps overlap: one whose read returns after another sweep has
      // already handled this run (and perhaps fired its retry) changes
      // nothing, or it would arm a second retry.
      if (armed.watching !== watching) return;
      if (isActiveRun(run.status)) {
         // Its own run, still running past the instants after it fired:
         // stuck, whether the next instant was held behind it or, with the
         // runs in flight at the cap, never fired at all.
         this.markStuck(target, armed, run, armed.nextFireAtMs, nowMs);
         return;
      }
      this.unstuck(target, armed, nowMs);
      delete armed.watching;
      if (armed.lastFire?.runId === run.id) {
         armed.lastFire.outcome =
            run.status === "MANIFEST_FILE_READY"
               ? "committed"
               : run.status === "FAILED"
                 ? "failed"
                 : "cancelled";
      }
      if (run.status === "MANIFEST_FILE_READY") {
         this.fireSucceeded(target, armed);
      } else if (
         run.status === "FAILED" &&
         // A shutdown, restart or a lapsed lease interrupted it: not the
         // schedule's failure.
         run.metadata?.errorCode !== RUN_INTERRUPTED_CODE
      ) {
         this.fireFailed(target, armed, {
            runId: run.id,
            code: failureCodeOf(run),
         });
      }
      if (
         run.status !== "FAILED" ||
         run.metadata?.errorRetryable !== true ||
         watching.retried
      ) {
         return;
      }
      const delayMs = this.jittered(RUN_RETRY_DELAY_MS);
      const retryAtMs = nowMs + delayMs;
      if (retryAtMs + delayMs > armed.nextFireAtMs) return;
      armed.retryBeforeMs = armed.nextFireAtMs;
      armed.nextFireAtMs = retryAtMs;
      armed.retryOf = run.id;
      logger.info("materialization.schedule.retry_due", {
         environmentName,
         packageName,
         versionId,
         retryOf: run.id,
         retryAt: new Date(retryAtMs).toISOString(),
      });
   }

   /**
    * Whether the run a due occurrence is held behind has settled, so the
    * occurrence may fire. A run created at or after the occurrence came due
    * that committed, and built what a fire builds ({@link buildsWholePackage}),
    * covers it: the schedule moves to the first instant after
    * that run began and fires only if that one has passed too. A run that is
    * gone no longer holds anything. A failed read leaves it held, to read
    * again on the next sweep. Sweeps can overlap, so one whose read returns
    * after another sweep has already released this hold (and perhaps held
    * the occurrence again) changes nothing.
    */
   private async heldRunSettled(
      target: {
         environmentName: string;
         packageName: string;
         versionId?: string;
      },
      armed: ScheduleState,
      nowMs: number,
   ): Promise<boolean> {
      const held = armed.heldBy!;
      const { environmentName, packageName, versionId } = target;
      let run;
      try {
         run = await this.materializationService.getMaterialization(
            environmentName,
            packageName,
            held.runId,
         );
      } catch (err) {
         if (armed.heldBy !== held) return false;
         if (err instanceof MaterializationNotFoundError) {
            this.unstuck(target, armed, nowMs);
            delete armed.heldBy;
            return true;
         }
         logger.warn("materialization.schedule.sweep_failed", {
            stage: "read_held_run",
            environmentName,
            packageName,
            versionId,
            code: errorCodeOf(err),
         });
         return false;
      }
      if (armed.heldBy !== held) return false;
      if (isActiveRun(run.status)) {
         this.markStuck(target, armed, run, held.dueAtMs, nowMs);
         return false;
      }
      this.unstuck(target, armed, nowMs);
      delete armed.heldBy;
      if (
         run.status === "MANIFEST_FILE_READY" &&
         run.createdAt.getTime() >= held.dueAtMs &&
         buildsWholePackage(run)
      ) {
         armed.nextFireAtMs = this.cron
            .nextAfter(armed.schedule, run.createdAt)
            .getTime();
         // The occurrence is consumed: a retry or a backoff armed for it
         // does not carry over to the next one.
         delete armed.retryOf;
         delete armed.retryBeforeMs;
         delete armed.createRetry;
         logger.info("materialization.schedule.skipped", {
            reason: "covered_by_run",
            environmentName,
            packageName,
            versionId,
            runId: run.id,
         });
      }
      return true;
   }

   /**
    * One more of a schedule's fires failed in a row. At
    * {@link FAILURE_STREAK_WARN} it is failing, warned once; it keeps
    * firing on its cron, never disarmed.
    */
   private fireFailed(
      target: ScheduleTarget,
      armed: ScheduleState,
      failure: { runId?: string; code?: string },
   ): void {
      const count = (armed.failureStreak?.count ?? 0) + 1;
      armed.failureStreak = {
         count,
         ...(failure.runId !== undefined ? { lastRunId: failure.runId } : {}),
         ...(failure.code !== undefined ? { code: failure.code } : {}),
      };
      if (count !== FAILURE_STREAK_WARN) return;
      logger.warn("materialization.schedule.failing", {
         ...target,
         failureStreak: count,
         ...(failure.runId !== undefined ? { runId: failure.runId } : {}),
         ...(failure.code !== undefined ? { code: failure.code } : {}),
      });
   }

   private fireSucceeded(target: ScheduleTarget, armed: ScheduleState): void {
      const count = armed.failureStreak?.count ?? 0;
      delete armed.failureStreak;
      if (count < FAILURE_STREAK_WARN) return;
      logger.info("materialization.schedule.recovered", {
         ...target,
         failedFires: count,
      });
   }

   /**
    * Mark a schedule stuck once one run (the one it is held behind, or the
    * one its own fire created) has kept it through {@link STUCK_INSTANTS}
    * of its cron's instants, from `firstInstantMs`: that one and the next.
    * Warned once, on entering; the run is not stopped.
    */
   private markStuck(
      target: ScheduleTarget,
      armed: ScheduleState,
      run: { id: string; createdAt: Date },
      /** The first of the schedule's instants the run has kept it from. */
      firstInstantMs: number,
      nowMs: number,
   ): void {
      if (armed.stuck?.runId === run.id) return;
      let lastInstantMs = firstInstantMs;
      for (let i = 1; i < STUCK_INSTANTS; i++) {
         lastInstantMs = this.cron
            .nextAfter(armed.schedule, new Date(lastInstantMs))
            .getTime();
      }
      if (nowMs < lastInstantMs) return;
      armed.stuck = {
         runId: run.id,
         sinceMs: nowMs,
         runStartedAtMs: run.createdAt.getTime(),
      };
      logger.warn("materialization.schedule.stuck", {
         ...target,
         runId: run.id,
         runningForMs: nowMs - run.createdAt.getTime(),
         heldSince: new Date(firstInstantMs).toISOString(),
      });
   }

   private unstuck(
      target: ScheduleTarget,
      armed: ScheduleState,
      nowMs: number,
   ): void {
      if (!armed.stuck) return;
      logger.info("materialization.schedule.unstuck", {
         ...target,
         runId: armed.stuck.runId,
         ranForMs: nowMs - armed.stuck.runStartedAtMs,
      });
      delete armed.stuck;
   }

   /**
    * A published version's schedulable cron, or null. Read from the loaded
    * version when it is in memory (as for a package), otherwise from its
    * publisher.json, without loading it. A version bound to a host's
    * manifest, or bound by one before (`hostOwned`), is the host's to build
    * (Guard 2). Publishing refuses an invalid
    * persistence policy, so an unloaded version needs only the schedule's own
    * condition: a cron that parses.
    */
   private async versionCron(
      env: MaterializationEnvironment,
      version: Version,
      /**
       * Whether it is the version its package's package-scoped schedule
       * fires for: its `latest` (scheduledVersions).
       */
      chosen: boolean,
      /** Set when it arms its package's package-scoped schedule. */
      choice: { followsLatest: boolean },
   ): Promise<string | Disarmed | null> {
      const loaded = env.peekVersion(version.packageName, version.versionId);
      if (
         version.manifestPath ||
         (env.isVersionHostOwned?.(version) ?? version.hostOwned)
      ) {
         // Its schedule is reported only when it is in memory: reading an
         // unloaded host-owned version's publisher.json on every sweep
         // would arm nothing.
         const cron = loaded?.getPackageMetadata().materialization?.schedule;
         return cron ? { disarmed: "host_owned", cron } : null;
      }
      if (loaded) {
         const cron = this.schedulableCron(loaded);
         if (typeof cron !== "string") return cron;
         const metadata = loaded.getPackageMetadata();
         const scope = scopeOf(metadata.scope, metadata.materialization);
         if (scope === null) return { disarmed: "invalid_policy", cron };
         if (scope === "version") return cron;
         choice.followsLatest = chosen;
         // Not `latest`: the package's schedule is armed for `latest`.
         return chosen ? cron : { disarmed: "not_latest", cron };
      }
      const manifest = await env
         .getVersionService()
         ?.publishedManifestOf(version);
      // A publish checked this publisher.json, so not reading it means the
      // version's tree is missing or damaged on disk. Its schedule cannot be
      // read: it is disarmed for that reason, which its package resource
      // and `/status` report while it lasts, and warned once as it begins.
      if (!manifest) {
         const target = {
            environmentName: env.getEnvironmentName(),
            packageName: version.packageName,
            versionId: version.versionId,
         };
         if (
            this.disarmed.get(scheduleKey(target))?.reason !==
            "publisher_json_unreadable"
         ) {
            // Disarmed until it is read; a read of the version fetches its
            // tree again from where it was published.
            logger.warn("materialization.schedule.skipped", {
               reason: "publisher_json_unreadable",
               ...target,
            });
         }
         return { disarmed: "publisher_json_unreadable", cron: null };
      }
      const materialization = manifest?.materialization as
         | { schedule?: unknown }
         | null
         | undefined;
      const schedule = materialization?.schedule;
      if (typeof schedule !== "string" || schedule === "") return null;
      // A scope a publish would refuse arms nothing. Under scope
      // `version` each version fires its own schedule over its own tables;
      // under scope `package` the versions share their tables, so only
      // `latest`'s schedule fires (the one version whose auto-run may build
      // them), never one per version.
      const scope = scopeOf(manifest?.scope, materialization);
      if (scope === null) return { disarmed: "invalid_policy", cron: schedule };
      // An invalid cron is the version's own, as on a loaded version.
      if (!this.cron.isValid(schedule)) {
         return { disarmed: "invalid_cron", cron: schedule };
      }
      if (scope !== "version" && !chosen) {
         return { disarmed: "not_latest", cron: schedule };
      }
      choice.followsLatest = scope !== "version";
      return schedule;
   }

   /**
    * The package's schedulable cron; null when it declares no
    * `materialization.schedule`; or why it is disarmed: a `manifestLocation`
    * (control-plane-driven — Guard 2); an invalid persistence policy (e.g. a
    * schedule beside a freshness window — the publish-gate rules); or an
    * unparseable cron. Skips are debug-logged (the policy issues are already
    * warned at package load), not warned each tick.
    */
   private schedulableCron(pkg: {
      getPackageMetadata(): {
         materialization?: { schedule?: string | null } | null;
         manifestLocation?: string | null;
         scope?: string | null;
      };
      persistencePolicyWarnings(): string[];
      getPackageName(): string;
   }): string | Disarmed | null {
      const metadata = pkg.getPackageMetadata();
      const schedule = metadata.materialization?.schedule ?? null;
      if (!schedule) return null;
      // Orchestrated: the control plane fires it.
      if (metadata.manifestLocation) {
         return { disarmed: "host_owned", cron: schedule };
      }
      if (pkg.persistencePolicyWarnings().length > 0) {
         logger.debug("materialization.schedule.skipped", {
            reason: "invalid_policy",
            packageName: pkg.getPackageName(),
         });
         return { disarmed: "invalid_policy", cron: schedule };
      }
      if (!this.cron.isValid(schedule)) {
         logger.debug("materialization.schedule.skipped", {
            reason: "invalid_cron",
            packageName: pkg.getPackageName(),
            schedule,
         });
         return { disarmed: "invalid_cron", cron: schedule };
      }
      return schedule;
   }

   /**
    * Return the package's arming state, (re)arming when it is new or its cron
    * changed.
    *
    * **First arm this process**: anchor to `nextAfter(lastScheduledFire)`. If
    * that is already past (it came due during downtime), it fires once on this
    * tick and jumps forward: exactly one catch-up, matching the control plane's
    * persisted-`next_fire_at` recovery, never a burst. With no recorded fire it
    * falls back to `nextAfter(now)`, so a never-fired schedule does not fire on
    * the arming tick (and a schedule set while the scheduler was disabled is not
    * caught up on first enable).
    *
    * **Cron changed**: re-arm from `nextAfter(now)`, with no catch-up for the
    * old cron.
    */
   private async arm(
      environmentName: string,
      packageName: string,
      key: string,
      schedule: string,
      nowMs: number,
      versionId?: string,
      /** Whether a move of `latest` overtook the sweep while it read. */
      overtaken: () => boolean = () => false,
      /** Whether it is the package-scoped schedule armed for `latest`. */
      follows = false,
   ): Promise<ScheduleState | null> {
      const existing = this.state.get(key);
      if (existing && existing.schedule === schedule) {
         return existing;
      }

      const recovered =
         existing === undefined
            ? await this.recoveryAnchor(
                 environmentName,
                 packageName,
                 key,
                 nowMs,
                 versionId,
              )
            : { at: new Date(nowMs) };
      // Sweeps overlap: another may have armed this schedule while this one
      // read its anchor. Arming it again would fire its catch-up twice, and
      // an arming from a cron edited since this sweep read it is newer than
      // this sweep's: it is never replaced. With a different cron this
      // sweep arms nothing, and the next reads the schedule afresh.
      const armedMeanwhile = this.state.get(key);
      if (armedMeanwhile !== existing) {
         return armedMeanwhile?.schedule === schedule ? armedMeanwhile : null;
      }
      if (recovered === null || overtaken()) return null;

      const armed: ScheduleState = {
         target: {
            environmentName,
            packageName,
            ...(versionId !== undefined ? { versionId } : {}),
         },
         schedule,
         nextFireAtMs: this.cron.nextAfter(schedule, recovered.at).getTime(),
         ...(recovered.lastFireAtMs !== undefined
            ? { lastFire: { atMs: recovered.lastFireAtMs } }
            : {}),
         // Flagged before it is stored, so a move of `latest` from here on
         // drops it.
         ...(follows
            ? {
                 followsLatest: true,
                 packageKey: `${environmentName}::${packageName}`,
              }
            : {}),
      };
      this.state.set(key, armed);
      return armed;
   }

   /**
    * The instant to compute the first `nextFireAt` from after a (re)start: the
    * newest recorded `scheduler` fire if any (also its `lastFireAtMs`), else
    * `now`. A failed read is
    * tried again on the next sweep (null: not armed yet), so a store blip at
    * boot does not give up the catch-up; only after
    * {@link ANCHOR_READ_ATTEMPTS} sweeps in a row fail does it arm from `now`.
    */
   private async recoveryAnchor(
      environmentName: string,
      packageName: string,
      key: string,
      nowMs: number,
      // A published version's own fires; undefined, the package's.
      versionId?: string,
   ): Promise<{ at: Date; lastFireAtMs?: number } | null> {
      try {
         const last =
            await this.materializationService.getLatestScheduledFireAt(
               environmentName,
               packageName,
               versionId,
            );
         this.anchorReadFailures.delete(key);
         return last
            ? { at: last, lastFireAtMs: last.getTime() }
            : { at: new Date(nowMs) };
      } catch (err) {
         const failures = (this.anchorReadFailures.get(key) ?? 0) + 1;
         if (failures < ANCHOR_READ_ATTEMPTS) {
            this.anchorReadFailures.set(key, failures);
            logger.warn("materialization.schedule.sweep_failed", {
               stage: "read_last_fire",
               environmentName,
               packageName,
               versionId,
               code: errorCodeOf(err),
            });
            return null;
         }
         this.anchorReadFailures.delete(key);
         logger.warn("materialization.schedule.armed_from_now", {
            reason: "last_fire_unread",
            environmentName,
            packageName,
            code: errorCodeOf(err),
         });
         return { at: new Date(nowMs) };
      }
   }

   /**
    * Fire a whole-package rebuild via the `createMaterialization` auto-run path:
    * an on-demand run with the `scheduler` trigger and `forceRefresh` set, so
    * no table is skipped as unchanged. A run already holding the slot holds
    * the occurrence (`held`): it fires once that run settles. Any other error
    * is logged and metered but never propagated. Standalone fires build
    * tables only; the indexed-dimension pass is a hosted two-phase job concern.
    */
   private async fire(
      environmentName: string,
      packageName: string,
      // A published version, built under its own slot; undefined for a
      // package with no versions.
      versionId?: string,
      /** The failed run this fire retries, for its log; undefined on the cron. */
      retryOf?: string,
   ): Promise<FireOutcome> {
      try {
         const run = await this.materializationService.createMaterialization(
            environmentName,
            packageName,
            {
               forceRefresh: true,
               trigger: "scheduler",
               ...(versionId !== undefined
                  ? { versionId: VersionRef.parse(versionId) }
                  : {}),
            },
         );
         recordScheduledFire(retryOf !== undefined ? "retried" : "fired");
         logger.info("materialization.schedule.fired", {
            environmentName,
            packageName,
            ...(versionId !== undefined ? { versionId } : {}),
            ...(retryOf !== undefined ? { retryOf } : {}),
         });
         return { kind: "fired", runId: run.id };
      } catch (err) {
         if (err instanceof MaterializationConflictError && !err.clears) {
            // The one conflict an auto-run meets that does not clear: the
            // package or version serves a host's manifest, or a host has
            // bound or built it, so a local run would build tables it
            // cannot serve. Not a run in the slot.
            recordScheduledFire("conflict");
            return { kind: "host_owned" };
         }
         if (err instanceof MaterializationConflictError) {
            const heldBy = err.active?.materializationId;
            // Warn, not debug: a run that holds the slot across fires is
            // stuck, and this is the only place it shows. Once per hold.
            logger.warn("materialization.schedule.skipped", {
               reason: "run_active",
               environmentName,
               packageName,
               versionId,
               ...(heldBy !== undefined ? { heldBy } : {}),
            });
            if (heldBy !== undefined) {
               recordScheduledFire("held");
               return { kind: "held", runId: heldBy };
            }
            recordScheduledFire("conflict");
            // A conflict that clears with no run named (a table another
            // run is writing) is tried again like any transient error.
            return { kind: "transient" };
         }
         recordScheduledFire("error");
         // The error taxonomy's retry class: `same_target` clears on its own
         // (a busy store, an exhausted pool, the memory governor's refusal),
         // so the occurrence stays due; anything else waits for the cron.
         const transient = errorRetry(err) === "same_target";
         logger.warn("materialization.schedule.failed", {
            environmentName,
            packageName,
            versionId,
            code: errorCodeOf(err),
            transient,
         });
         return transient
            ? { kind: "transient" }
            : { kind: "failed", code: errorCodeOf(err) };
      }
   }
}

/**
 * Whether an armed schedule fires now: its occurrence has come due, no run
 * holds it, and it is not waiting out a backoff after a transient create
 * error.
 */
function isDue(armed: ScheduleState, nowMs: number): boolean {
   if (armed.heldBy) return false;
   if (nowMs < armed.nextFireAtMs) return false;
   return !(armed.createRetry && nowMs < armed.createRetry.retryAtMs);
}

/**
 * A failed run's error code: the run's own (`metadata.errorCode`, such as
 * `RUN_TIMED_OUT`), else the first a source failure reports, for the
 * failing schedule's log and state. Undefined when none says.
 */
function failureCodeOf(run: {
   metadata?: Record<string, unknown> | null;
   manifest?: { failures?: Record<string, { code?: string }> | null } | null;
}): string | undefined {
   const own = run.metadata?.errorCode;
   if (typeof own === "string") return own;
   for (const failure of Object.values(run.manifest?.failures ?? {})) {
      if (failure.code) return failure.code;
   }
   return undefined;
}

/** A schedule's key in the scheduler's maps. */
function scheduleKey(target: ScheduleTarget): string {
   const { environmentName, packageName, versionId } = target;
   return versionId === undefined
      ? `${environmentName}::${packageName}`
      : `${environmentName}::${packageName}@${versionId}`;
}

/** A fire's outcome, as a schedule's `lastOutcome` reports it. */
const LAST_OUTCOME: Record<
   FireOutcome["kind"],
   NonNullable<ScheduleView["lastOutcome"]>
> = {
   fired: "fired",
   held: "held",
   transient: "create_failed",
   failed: "create_failed",
   host_owned: "host_owned",
};

/** The state an armed schedule is in now. */
function scheduleStateOf(
   armed: ScheduleState,
   nowMs: number,
): ScheduleView["state"] {
   if (armed.hostOwned) return "disarmed";
   if (armed.stuck) return "stuck";
   if (armed.heldBy || armed.capped) return "held";
   return nowMs >= armed.nextFireAtMs ? "due" : "armed";
}

/** An armed schedule as its package resource reports it. */
function describeArmed(armed: ScheduleState, nowMs: number): ScheduleView {
   const state = scheduleStateOf(armed, nowMs);
   // Due, and waiting out a backoff: it fires when the backoff ends.
   const nextFireAtMs =
      armed.createRetry && !armed.heldBy
         ? Math.max(armed.nextFireAtMs, armed.createRetry.retryAtMs)
         : armed.nextFireAtMs;
   const heldBy = armed.stuck?.runId ?? armed.heldBy?.runId;
   const last = armed.lastFire;
   const reason = armed.hostOwned
      ? "host_owned"
      : state === "held" && armed.capped && !armed.heldBy
        ? "at_capacity"
        : undefined;
   return {
      cron: armed.schedule,
      state,
      failureStreak: armed.failureStreak?.count ?? 0,
      ...(state !== "disarmed"
         ? { nextFireAt: new Date(nextFireAtMs).toISOString() }
         : {}),
      ...(last ? { lastFireAt: new Date(last.atMs).toISOString() } : {}),
      ...(last?.runId !== undefined ? { lastRunId: last.runId } : {}),
      ...(last?.outcome !== undefined ? { lastOutcome: last.outcome } : {}),
      ...((state === "held" || state === "stuck") && heldBy !== undefined
         ? { heldBy }
         : {}),
      ...(reason !== undefined ? { reason } : {}),
   };
}
