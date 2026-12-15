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
 * `reason`, `failed`, `sweep_failed` with its `stage`, `armed_from_now`).
 */

import { errorCodeOf } from "../../../error_code";
import type { MaterializationSchedulerConfig } from "../../../config";
import { MaterializationConflictError } from "../../../errors";
import { logger } from "../../../logger";
import {
   recordScheduledFire,
   recordSchedulerFireSkipped,
} from "./run_telemetry";
import { CronEvaluator } from "./cron_evaluator";
import type { MaterializationEnvironment, MaterializationHost } from "../host";
import type { MaterializationService } from "./materialization_service";
import { VersionRef } from "../../identity";
import { resolvePackageScope } from "../../package_manifest";
import type { Version } from "../../../storage/DatabaseInterface";
import { compareSemver } from "../../versions/semver";

/**
 * Per-schedule arming state, keyed by `${environmentName}::${packageName}`,
 * or `${environmentName}::${packageName}@${versionId}` for a published
 * version.
 */
interface ScheduleState {
   /** The cron the state was armed from; a change re-arms `nextFireAtMs`. */
   schedule: string;
   /** Epoch ms of the next due fire (`cron.nextAfter`, strictly future when armed). */
   nextFireAtMs: number;
   /** Epoch ms of the last fire attempt, or null if never fired. */
   lastFiredAtMs: number | null;
}

/** When a version was created, in epoch ms; 0 when unknown. */
function createdMs(version: Version): number {
   return version.createdAt instanceof Date ? version.createdAt.getTime() : 0;
}

/**
 * Each package's newest active version, by SemVer precedence, ties broken
 * by when the version was created.
 */
function newestVersions(active: readonly Version[]): Map<string, Version> {
   const newest = new Map<string, Version>();
   for (const version of active) {
      const held = newest.get(version.packageName);
      const order = held
         ? compareSemver(version.versionId, held.versionId) ||
           createdMs(version) - createdMs(held)
         : 1;
      if (order > 0) newest.set(version.packageName, version);
   }
   return newest;
}

/**
 * A version's materialization scope, read from either home in its
 * publisher.json; null when the two conflict, which a publish refuses and
 * which arms nothing. One reading for a loaded version and an unloaded one.
 */
function scopeOf(root: unknown, materialization: unknown): string | null {
   try {
      return resolvePackageScope(root, materialization).scope;
   } catch {
      return null;
   }
}

/**
 * Most packages one tick fires, a stampede guard: a burst of due packages
 * fires over several ticks, and a capped package fires on a later one.
 */
const MAX_FIRES_PER_TICK = 10;

/**
 * Standalone materialization scheduler: fires a loaded package's
 * `materialization.schedule` cron so a publisher with no control plane can
 * rebuild on a cadence.
 *
 * **Orchestration safety (two independent guards):**
 *   1. Disabled by default: only constructed when
 *      {@link getMaterializationSchedulerConfig} returns non-null
 *      (`PUBLISHER_LOCAL_MATERIALIZATION_SCHEDULER`), which an orchestrated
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
 * loads (through the memory governor) only when its cron comes due. Archiving a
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
   /** Versions whose unreadable publisher.json was already warned about. */
   private readonly unreadableVersions = new Set<string>();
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

   constructor(
      private readonly host: Pick<MaterializationHost, "getLoadedEnvironments">,
      private readonly materializationService: MaterializationService,
      private readonly config: MaterializationSchedulerConfig,
      cron?: CronEvaluator,
   ) {
      this.cron = cron ?? new CronEvaluator();
      this.maxFiresPerTick = config.maxFiresPerTick ?? MAX_FIRES_PER_TICK;
   }

   /** Begin the periodic sweep. Idempotent; the interval is `unref`'d. */
   public start(): void {
      this.stopped = false;
      if (this.timer !== null) return;
      this.timer = setInterval(() => {
         void this.tick();
      }, this.config.tickIntervalMs);
      (
         this.timer as ReturnType<typeof setInterval> & { unref?: () => void }
      ).unref?.();
      logger.info("materialization.schedule.started", {
         intervalMs: this.config.tickIntervalMs,
      });
   }

   /** Stop the periodic sweep. Idempotent. */
   public stop(): void {
      this.stopped = true;
      if (this.timer !== null) {
         clearInterval(this.timer);
         this.timer = null;
      }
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
      await this.sweep(nowMs);
   }

   private async sweep(nowMs: number): Promise<void> {
      const seen = new Set<string>();
      const sweep = { fired: 0 };

      // Each step checks `stopped`: once a shutdown begins, the sweep reads
      // no more of a store that is closing.
      for (const env of this.host.getLoadedEnvironments()) {
         if (this.stopped) return;
         const environmentName = env.getEnvironmentName();
         for (const pkg of env.getLoadedPackages()) {
            if (this.stopped) return;
            const packageName = pkg.getPackageName();
            await this.sweepOne(
               { environmentName, packageName },
               () => this.schedulableCron(pkg),
               seen,
               sweep,
               nowMs,
            );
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
         const newest = newestVersions(active);
         for (const version of active) {
            if (this.stopped) return;
            await this.sweepOne(
               {
                  environmentName,
                  packageName: version.packageName,
                  versionId: version.versionId,
               },
               () =>
                  this.versionCron(
                     env,
                     version,
                     newest.get(version.packageName) === version,
                  ),
               seen,
               sweep,
               nowMs,
            );
         }
      }

      for (const key of [...this.state.keys()]) {
         if (!seen.has(key)) this.state.delete(key);
      }
   }

   /**
    * Arm one schedule (a package's, or a published version's), and fire it
    * when it is due. Never throws: a failure is logged and the sweep goes on.
    */
   private async sweepOne(
      target: {
         environmentName: string;
         packageName: string;
         versionId?: string;
      },
      cronOf: () => string | null | Promise<string | null>,
      seen: Set<string>,
      sweep: { fired: number },
      nowMs: number,
   ): Promise<void> {
      if (this.stopped) return;
      const { environmentName, packageName, versionId } = target;
      const key =
         versionId === undefined
            ? `${environmentName}::${packageName}`
            : `${environmentName}::${packageName}@${versionId}`;
      try {
         const schedule = await cronOf();
         // A stop() while the schedule was read (a version's manifest)
         // arms nothing: arming reads the store.
         if (this.stopped) return;
         if (schedule === null) {
            // Not a standalone-schedulable package (no cron, orchestrated,
            // or invalid policy/cron) — drop any stale arming state.
            this.state.delete(key);
            return;
         }
         seen.add(key);

         const armed = await this.arm(
            environmentName,
            packageName,
            key,
            schedule,
            nowMs,
            versionId,
         );
         if (nowMs < armed.nextFireAtMs) return; // not due yet

         if (sweep.fired >= this.maxFiresPerTick) {
            // Stampede guard: leave it due; it fires on a later tick.
            return;
         }
         // A sweep that resumed after stop() fires nothing.
         if (this.stopped) return;
         // Checked and set with no await between, so two sweeps never both
         // fire one schedule.
         const running = this.firing.get(key);
         if (running) {
            recordSchedulerFireSkipped();
            running.skipped += 1;
            const runningForMs = Date.now() - running.startedAtMs;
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
         const entry = { startedAtMs: Date.now(), skipped: 0 };
         this.firing.set(key, entry);
         try {
            await this.fire(environmentName, packageName, versionId);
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
                     ranForMs: Date.now() - entry.startedAtMs,
                  },
               );
            }
         }
         sweep.fired++;
         // Advance regardless of outcome so a persistent failure retries on
         // the next cron occurrence (cron cadence), never every tick.
         armed.nextFireAtMs = this.cron
            .nextAfter(schedule, new Date(nowMs))
            .getTime();
         armed.lastFiredAtMs = nowMs;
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
      /** Whether it is its package's newest active version. */
      newest: boolean,
   ): Promise<string | null> {
      if (version.manifestPath || version.hostOwned) return null;
      const loaded = env.peekVersion(version.packageName, version.versionId);
      if (loaded) {
         const cron = this.schedulableCron(loaded);
         const metadata = loaded.getPackageMetadata();
         const scope = scopeOf(metadata.scope, metadata.materialization);
         return cron !== null &&
            scope !== null &&
            (newest || scope === "version")
            ? cron
            : null;
      }
      const manifest = await env
         .getVersionService()
         ?.publishedManifestOf(version);
      // A publish checked this publisher.json, so not reading it means the
      // version's tree is missing or damaged on disk. Its schedule cannot be
      // read, and the version stays in the sweep, so say so once rather
      // than every tick.
      const unreadableKey = `${env.getEnvironmentName()}::${version.packageName}@${version.versionId}`;
      if (!manifest) {
         if (!this.unreadableVersions.has(unreadableKey)) {
            this.unreadableVersions.add(unreadableKey);
            // Skipped until it loads; a read of the version fetches its
            // tree again from where it was published.
            logger.warn("materialization.schedule.skipped", {
               reason: "publisher_json_unreadable",
               environmentName: env.getEnvironmentName(),
               packageName: version.packageName,
               versionId: version.versionId,
            });
         }
         return null;
      }
      this.unreadableVersions.delete(unreadableKey);
      const materialization = manifest?.materialization as
         | { schedule?: unknown }
         | null
         | undefined;
      const schedule = materialization?.schedule;
      if (typeof schedule !== "string" || schedule === "") return null;
      // A scope a publish would refuse arms nothing. Under scope
      // `version` each version fires its own schedule over its own tables;
      // under scope `package` the versions share their tables, so only the
      // newest active version's schedule fires (a shared table takes the
      // newest active version's declaration), never one per version.
      const scope = scopeOf(manifest?.scope, materialization);
      if (scope === null) return null;
      if (scope !== "version" && !newest) return null;
      if (!this.cron.isValid(schedule)) return null;
      return schedule;
   }

   /**
    * The package's schedulable cron, or null when it must be skipped: no
    * `materialization.schedule`; a `manifestLocation` (control-plane-driven —
    * Guard 2); an invalid persistence policy (e.g. a schedule beside a
    * freshness window — the publish-gate rules); or an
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
   }): string | null {
      const metadata = pkg.getPackageMetadata();
      const schedule = metadata.materialization?.schedule ?? null;
      if (!schedule) return null;
      if (metadata.manifestLocation) return null; // orchestrated — CP fires it
      if (pkg.persistencePolicyWarnings().length > 0) {
         logger.debug("materialization.schedule.skipped", {
            reason: "invalid_policy",
            packageName: pkg.getPackageName(),
         });
         return null;
      }
      if (!this.cron.isValid(schedule)) {
         logger.debug("materialization.schedule.skipped", {
            reason: "invalid_cron",
            packageName: pkg.getPackageName(),
            schedule,
         });
         return null;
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
   ): Promise<ScheduleState> {
      const existing = this.state.get(key);
      if (existing && existing.schedule === schedule) {
         return existing;
      }

      const anchor =
         existing === undefined
            ? await this.recoveryAnchor(
                 environmentName,
                 packageName,
                 nowMs,
                 versionId,
              )
            : new Date(nowMs);

      const armed: ScheduleState = {
         schedule,
         nextFireAtMs: this.cron.nextAfter(schedule, anchor).getTime(),
         lastFiredAtMs: existing?.lastFiredAtMs ?? null,
      };
      this.state.set(key, armed);
      return armed;
   }

   /**
    * The instant to compute the first `nextFireAt` from after a (re)start: the
    * newest recorded `scheduler` fire if any, else `now`. Any lookup failure
    * degrades to `now` (no catch-up) so arming always succeeds.
    */
   private async recoveryAnchor(
      environmentName: string,
      packageName: string,
      nowMs: number,
      // A published version's own fires; undefined, the package's.
      versionId?: string,
   ): Promise<Date> {
      try {
         const last =
            await this.materializationService.getLatestScheduledFireAt(
               environmentName,
               packageName,
               versionId,
            );
         return last ?? new Date(nowMs);
      } catch (err) {
         logger.warn("materialization.schedule.armed_from_now", {
            reason: "last_fire_unread",
            environmentName,
            packageName,
            code: errorCodeOf(err),
         });
         return new Date(nowMs);
      }
   }

   /**
    * Fire a whole-package rebuild via the `createMaterialization` auto-run path
    * (identical to an on-demand run but for the `trigger` label). An
    * already-active materialization coalesces (the in-flight build covers this
    * occurrence); any other error is logged and metered but never propagated.
    * Standalone fires build tables only; the indexed-dimension pass is a hosted
    * two-phase job concern.
    */
   private async fire(
      environmentName: string,
      packageName: string,
      // A published version, built under its own slot; undefined for a
      // package with no versions.
      versionId?: string,
   ): Promise<void> {
      try {
         await this.materializationService.createMaterialization(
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
         recordScheduledFire("fired");
         logger.info("materialization.schedule.fired", {
            environmentName,
            packageName,
            ...(versionId !== undefined ? { versionId } : {}),
         });
      } catch (err) {
         if (err instanceof MaterializationConflictError) {
            recordScheduledFire("conflict");
            // Warn, not debug: a conflict that persists across fires is a
            // stuck run, and this is the only place it shows.
            logger.warn("materialization.schedule.skipped", {
               reason: "run_active",
               environmentName,
               packageName,
               versionId,
            });
            return;
         }
         recordScheduledFire("error");
         logger.warn("materialization.schedule.failed", {
            environmentName,
            packageName,
            versionId,
            code: errorCodeOf(err),
         });
      }
   }
}
