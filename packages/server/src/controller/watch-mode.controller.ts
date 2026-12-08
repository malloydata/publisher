// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { recordPackageReload } from "../package_state_metrics";
import chokidar, { FSWatcher } from "chokidar";
import { EventEmitter } from "events";
import path from "path";
import { components } from "../api";
import { EnvironmentNotFoundError } from "../errors";
import { logger } from "../logger";
import { assertSafePackageName } from "../path_safety";
import type { PackageLookup } from "../service/environment_ports";
import { EnvironmentStore } from "../service/environment_store";
import type { Environment } from "../service/environment";
import { parseEnvironmentName, parsePackageName } from "../service/identity";
import {
   workflowFileServed,
   workflowFileServedExactly,
} from "../service/skills/package_workflows";
import { refuseUnderSimulation } from "../service/simulation";

type WatchStatusRes = components["schemas"]["WatchStatus"];

// Package assets: they trigger a live-reload event but no recompile.
const ASSET_EXTS = new Set([
   ".html",
   ".htm",
   ".css",
   ".js",
   ".mjs",
   ".json",
   ".png",
   ".jpg",
   ".jpeg",
   ".gif",
   ".svg",
   ".webp",
   ".ico",
   ".woff",
   ".woff2",
]);
const MODEL_EXTS = new Set([".malloy", ".malloynb", ".md"]);

/**
 * How long a package's files must stay quiet before watch mode reloads it. An
 * editor that saves several files, or a formatter or `git checkout` that
 * rewrites a tree, raises its events over a few tens of milliseconds, so the
 * window is long enough to hold one such burst and short enough that a single
 * save still shows up as an instant edit.
 */
export const WATCH_RELOAD_DEBOUNCE_MS = 200;

export interface CoalescedReloadOptions {
   /** Quiet time, from the last event for a key, before its reload starts. */
   debounceMs?: number;
   /** The timer functions, replaceable so a test owns the clock. */
   setTimer?: (fn: () => void, ms: number) => unknown;
   clearTimer?: (timer: unknown) => void;
}

/**
 * A reload per key that waits for quiet and never queues behind itself. The
 * reload starts once no event for its key has arrived for `debounceMs`, each
 * event restarting that window, so a burst of N events costs one reload,
 * started after the last. One runs at a time per key: a window that ends while
 * a reload runs makes it run once more when it finishes, so the last event is
 * never left unloaded. Every caller gets the result of the last run its key
 * had. `cancel()` drops every pending window (its callers get `false`) and
 * any follow-up a running reload owes, for a watcher that is going away.
 */
export type CoalescedReloads<K> = ((key: K) => Promise<boolean>) & {
   cancel(): void;
};

export function coalescedReloads<K>(
   reload: (key: K) => Promise<boolean>,
   {
      debounceMs = WATCH_RELOAD_DEBOUNCE_MS,
      setTimer = (fn, ms) => setTimeout(fn, ms),
      clearTimer = (timer) => clearTimeout(timer as NodeJS.Timeout),
   }: CoalescedReloadOptions = {},
): CoalescedReloads<K> {
   interface Slot {
      timer: unknown;
      running: boolean;
      dirty: boolean;
      waiters: Array<(ok: boolean) => void>;
   }
   const slots = new Map<K, Slot>();

   const run = async (key: K, slot: Slot): Promise<void> => {
      slot.running = true;
      let ok = false;
      try {
         do {
            slot.dirty = false;
            ok = await reload(key);
         } while (slot.dirty);
      } catch (error) {
         // Its callers see only false, so the error is logged here.
         logger.error("Watch: a reload threw", { error });
         ok = false;
      }
      slot.running = false;
      // An event during the run has restarted the window; its run answers
      // everyone still waiting.
      if (slot.timer !== undefined) return;
      slots.delete(key);
      for (const resolve of slot.waiters) resolve(ok);
   };

   const reloadOf = (key: K): Promise<boolean> => {
      let slot = slots.get(key);
      if (!slot) {
         slot = { timer: undefined, running: false, dirty: false, waiters: [] };
         slots.set(key, slot);
      }
      const owned = slot;
      if (owned.timer !== undefined) clearTimer(owned.timer);
      owned.timer = setTimer(() => {
         owned.timer = undefined;
         if (owned.running) owned.dirty = true;
         else void run(key, owned);
      }, debounceMs);
      return new Promise<boolean>((resolve) => owned.waiters.push(resolve));
   };
   return Object.assign(reloadOf, {
      cancel(): void {
         for (const [key, slot] of slots) {
            slot.dirty = false;
            if (slot.timer !== undefined) {
               clearTimer(slot.timer);
               slot.timer = undefined;
            }
            if (slot.running) continue; // its run answers its waiters
            slots.delete(key);
            for (const resolve of slot.waiters) resolve(false);
         }
      },
   });
}

/**
 * The package a watched file belongs to: the first folder under the
 * environment directory. None for a file at the environment root or outside
 * it, and none under a folder whose name starts with `.`. Those are the
 * server's own (`.staging`, `.retired`, `.legacy`, `.install-records`,
 * `.storage-destinations`), which an install writes and removes as it runs,
 * or an editor's or VCS's: never a package, since no package name starts
 * with `.` (assertSafePackageName).
 */
export function watchedPackageOf(
   watchPath: string,
   filePath: string,
): string | null {
   const segments = path.relative(watchPath, filePath).split(path.sep);
   const [first] = segments;
   if (segments.length < 2 || !first || first.startsWith(".")) return null;
   return first;
}

/**
 * Whether the watcher skips a path: anything at the environment root whose
 * name starts with `.`, so nothing under the server's own folders is watched
 * (see watchedPackageOf), and any file that is neither a model, an asset nor
 * one `servesFile` says a skill set serves.
 */
export function ignoredByWatch(
   watchPath: string,
   filePath: string,
   stats?: { isFile(): boolean },
   servesFile: (filePath: string) => boolean = () => false,
): boolean {
   if (
      path.relative(watchPath, path.dirname(filePath)) === "" &&
      path.basename(filePath).startsWith(".")
   ) {
      return true;
   }
   if (!stats?.isFile()) return false;
   const ext = path.extname(filePath).toLowerCase();
   return !MODEL_EXTS.has(ext) && !ASSET_EXTS.has(ext) && !servesFile(filePath);
}

export class WatchModeController {
   watchingPath: string | null;
   watchingEnvironmentName: string | null;
   watcher: FSWatcher | null = null;
   // The current watcher's package reloads, cancelled with it so a window still
   // open when it closes never reloads a package of an environment no longer
   // watched.
   private reloads: CoalescedReloads<string> | null = null;
   // Serializes ensureWatching: concurrent callers that both close and
   // recreate the watcher would orphan one and leak its OS file handles.
   private setupChain: Promise<void> | null = null;
   /**
    * Per-package change bus, event name `<environmentName>/<packageName>`,
    * feeding the SSE live-reload endpoint. Emits `{ path, kind }`.
    */
   public events = new EventEmitter();

   constructor(
      private environmentStore: PackageLookup & {
         readonly serverRootPath: string;
      },
      /** The reload window's timers: a test replaces them to own the clock. */
      private readonly reloadTimers: CoalescedReloadOptions = {},
   ) {
      this.watchingPath = null;
      this.watchingEnvironmentName = null;
      // One live-reload listener per open browser tab.
      this.events.setMaxListeners(100);
   }

   /**
    * Idempotent: starts watching `environmentName` if not already.
    *
    * Throws if the environment can't be resolved; never falls back to a
    * `<serverRoot>/<envName>` path, which URL-encoded traversal could
    * control. Callers must validate the env name first.
    */
   public async ensureWatching(
      environmentName: string,
      /**
       * The environment, already resolved: for a caller inside the store's
       * initialization, where a lookup would wait for that initialization.
       */
      resolved?: Environment,
   ): Promise<void> {
      if (this.watchingEnvironmentName === environmentName && this.watcher) {
         return;
      }
      // Re-check the guard once any in-flight setup has finished.
      const run = (this.setupChain ?? Promise.resolve())
         .catch(() => {})
         .then(async () => {
            if (
               this.watchingEnvironmentName === environmentName &&
               this.watcher
            ) {
               return;
            }
            const env =
               resolved ??
               (await this.environmentStore.getEnvironment(
                  parseEnvironmentName(environmentName),
                  false,
               ));
            const watchPath = env.getEnvironmentPath();
            if (this.watcher) {
               await this.watcher.close();
               this.watcher = null;
            }
            this.reloads?.cancel();
            this.startWatcher(environmentName, watchPath, env);
         });
      this.setupChain = run;
      await run;
   }

   /** Whether watch mode is currently running for the given env. */
   public isWatching(environmentName: string): boolean {
      return !!this.watcher && this.watchingEnvironmentName === environmentName;
   }

   private startWatcher(
      watchName: string,
      watchPath: string,
      environment: Environment,
   ) {
      this.watchingEnvironmentName = watchName;
      this.watchingPath = watchPath;
      // A skill set holds scripts and data of any extension, and its listing
      // is read at load, so a change to a file a skill serves is a reload. The
      // exact answer reads the skill's `.skillignore`, so the per-file filter,
      // which runs for every file the watcher walks and cannot wait, uses the
      // answer by name alone.
      const workflowFileAt = (filePath: string) => {
         const [pkgName, ...within] = path
            .relative(watchPath, filePath)
            .split(path.sep);
         if (!pkgName || within.length === 0) return undefined;
         const pkg = environment
            .getLoadedPackages()
            .find((p) => p.getPackageName() === pkgName);
         return pkg === undefined
            ? undefined
            : {
                 packagePath: path.join(watchPath, pkgName),
                 watched: pkg.workflowPaths(),
                 relative: within.join("/"),
              };
      };
      const servesWorkflowFile = (filePath: string): boolean => {
         const at = workflowFileAt(filePath);
         return (
            at !== undefined &&
            workflowFileServed(at.packagePath, at.watched, at.relative)
         );
      };
      const servesWorkflowFileExactly = async (
         filePath: string,
      ): Promise<boolean> => {
         const at = workflowFileAt(filePath);
         return (
            at !== undefined &&
            (await workflowFileServedExactly(
               at.packagePath,
               at.watched,
               at.relative,
            ))
         );
      };
      const workflowPathsOf = (pkgName: string): readonly string[] =>
         environment
            .getLoadedPackages()
            .find((p) => p.getPackageName() === pkgName)
            ?.workflowPaths() ?? [];
      // The per-file filter dropped what a newly declared set holds, and on macOS a save to a file nothing watches raises no directory event.
      const watchDeclared = (pkgName: string, declared: string[]) => {
         if (declared.length === 0) return;
         const roots = declared.map((rel) =>
            path.join(watchPath, pkgName, ...rel.split("/")),
         );
         const dirs = Object.keys(this.watcher?.getWatched() ?? {}).filter(
            (dir) =>
               roots.some(
                  (root) => dir === root || dir.startsWith(root + path.sep),
               ),
         );
         if (dirs.length > 0) this.watcher?.add(dirs);
      };
      this.watcher = chokidar.watch(this.watchingPath, {
         ignored: (filePath, stats) =>
            ignoredByWatch(watchPath, filePath, stats, servesWorkflowFile),
         ignoreInitial: true,
      });
      // Recompile just the changed file's package. An env-level reload would
      // not do: Environment.update() refreshes metadata and connections but
      // never recompiles packages. Returns false on a compile error (e.g. a
      // half-typed model saved mid-edit).
      const reloadPackage = coalescedReloads(async (pkgName: string) => {
         try {
            const environment = await this.environmentStore.getEnvironment(
               parseEnvironmentName(watchName),
               false,
            );
            const declaredBefore = new Set(workflowPathsOf(pkgName));
            await environment.getPackage(parsePackageName(pkgName), true);
            watchDeclared(
               pkgName,
               workflowPathsOf(pkgName).filter((p) => !declaredBefore.has(p)),
            );
            recordPackageReload("watch", "success");
            logger.info(
               `Watch: recompiled package "${pkgName}" in environment "${watchName}"`,
            );
            return true;
         } catch (error) {
            recordPackageReload("watch", "failure");
            logger.error(
               `Watch: failed to recompile package "${pkgName}" in environment "${watchName}"`,
               { error },
            );
            return false;
         }
      }, this.reloadTimers);
      this.reloads = reloadPackage;
      const onEvent =
         (kind: "add" | "change" | "unlink") => async (filePath: string) => {
            logger.info(`Watch ${kind}: ${filePath}; environment=${watchName}`);
            // Packages are env/<pkg>/...; a file at the env root, or under
            // one of the server's own dot-directories, is no package's.
            const pkgName = watchedPackageOf(watchPath, filePath);
            if (!pkgName) return;

            // Assets need only the live-reload fanout. A model edit signals
            // only once it recompiles, so a transient syntax error doesn't
            // bounce open pages into a compile error or 404.
            const ext = path.extname(filePath).toLowerCase();
            const recompile =
               MODEL_EXTS.has(ext) ||
               (await servesWorkflowFileExactly(filePath));
            // The per-file filter does not read `.skillignore`, so a file it rules out can get here.
            if (!recompile && !ASSET_EXTS.has(ext)) return;
            if (recompile) {
               const recompiled = await reloadPackage(pkgName);
               if (!recompiled) return;
            }
            this.events.emit(`${watchName}/${pkgName}`, {
               path: filePath,
               kind,
            });
         };
      this.watcher.on("add", onEvent("add"));
      this.watcher.on("change", onEvent("change"));
      this.watcher.on("unlink", onEvent("unlink"));
   }

   /** What is being watched: the admin API's `watch-mode` resource. */
   public current(): WatchStatusRes {
      return {
         enabled: !!this.watchingPath,
         watchingPath: this.watchingPath ?? "",
         environmentName: this.watchingEnvironmentName ?? "",
      };
   }

   /**
    * Watches `environmentName`, replacing any other watch. Throws a
    * BadRequestError for an unsafe name and an EnvironmentNotFoundError for an
    * environment that is not configured or has no packages. Refused under
    * simulated materialization, whose watched set is fixed at startup.
    */
   public async watch(environmentName: string): Promise<WatchStatusRes> {
      refuseUnderSimulation("changing watch mode");
      assertSafePackageName(environmentName);
      const environmentManifest =
         await EnvironmentStore.reloadEnvironmentManifest(
            this.environmentStore.serverRootPath,
         );
      const environment = environmentManifest.environments.find(
         (e) => e.name === environmentName,
      );
      if (
         !environment ||
         !environment.packages ||
         environment.packages.length === 0
      ) {
         throw new EnvironmentNotFoundError(
            `Environment ${environmentName} not found or has no packages`,
         );
      }
      await this.ensureWatching(environmentName);
      return this.current();
   }

   /** Stops watching. Idempotent. Refused under simulation, as {@link watch} is. */
   public async unwatch(): Promise<void> {
      refuseUnderSimulation("changing watch mode");
      if (this.watcher) {
         await this.watcher.close();
         this.watcher = null;
      }
      this.reloads?.cancel();
      this.reloads = null;
      this.watchingPath = null;
      this.watchingEnvironmentName = null;
   }
}
