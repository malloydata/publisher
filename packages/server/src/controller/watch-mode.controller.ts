// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { recordPackageReload } from "../service/server_root/package_state_metrics";
import chokidar, { FSWatcher } from "chokidar";
import { EventEmitter } from "events";
import path from "path";
import { EnvironmentNotFoundError } from "../errors";
import { logger } from "../logger";
import { withCompileReason } from "../model_compiles";
import { assertSafePackageName } from "../path_safety";
import type { PackageLookup } from "../service/server_root/environment_ports";
import { EnvironmentStore } from "../service/server_root/environment_store";
import type { Environment } from "../service/environment/environment";
import {
   parseEnvironmentName,
   parsePackageName,
} from "../service/core/identity";
import {
   workflowFileServed,
   workflowFileServedExactly,
} from "../service/skills/package_workflows";
import {
   folderOfPackageFiles,
   namesPackageFile,
} from "../service/inputs/package_data";
import { refuseUnderSimulation } from "../service/core/simulation";

/** The admin API's `WatchMode` (`admin-api-doc.yaml`): empty strings when off. */
type WatchStatusRes = {
   enabled: boolean;
   environmentName: string;
   watchingPath: string;
};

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
// A `.malloynb` is not read, but adding or deleting one changes the
// package's `malloynb-ignored` warnings, which a reload refreshes.
const MODEL_EXTS = new Set([".malloy", ".malloynb", ".md"]);

/**
 * A reload per key that never queues behind itself: one runs at a time, and an
 * event that arrives while it does sets a flag that makes it run once more, so
 * a burst of N events costs two loads, the second started after the last event.
 * Every caller gets the result of the last run its key had.
 */
export function coalescedReloads<K>(
   reload: (key: K) => Promise<boolean>,
): (key: K) => Promise<boolean> {
   const running = new Map<K, { dirty: boolean; done: Promise<boolean> }>();
   return (key) => {
      const slot = running.get(key);
      if (slot) {
         slot.dirty = true;
         return slot.done;
      }
      const fresh = { dirty: false, done: Promise.resolve(false) };
      fresh.done = (async () => {
         try {
            let ok: boolean;
            do {
               fresh.dirty = false;
               ok = await reload(key);
            } while (fresh.dirty);
            return ok;
         } finally {
            running.delete(key);
         }
      })();
      running.set(key, fresh);
      return fresh.done;
   };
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

/** A watched file: its package, that package's root, and the path inside it. */
interface WatchedFile {
   packageName: string;
   packageRoot: string;
   /** The path inside the package, by segment. Never empty. */
   within: string[];
}

/**
 * Where a watched file is. A watched package (watch mode) is its source
 * directory, `liveRoots` by package name, and a file under one belongs to it.
 * Any other package is a folder under the environment directory, found by
 * the first segment (watchedPackageOf); a folder there named for a watched
 * package (an older release's link to its source) is no package's, since its
 * source is watched at its root.
 */
export function locateWatched(
   watchPath: string,
   liveRoots: ReadonlyMap<string, string>,
   filePath: string,
): WatchedFile | null {
   for (const [packageName, packageRoot] of liveRoots) {
      const within = insideOf(packageRoot, filePath);
      if (within === undefined) continue;
      return within.length === 0 ? null : { packageName, packageRoot, within };
   }
   const packageName = watchedPackageOf(watchPath, filePath);
   if (packageName === null || liveRoots.has(packageName)) return null;
   const packageRoot = path.join(watchPath, packageName);
   return {
      packageName,
      packageRoot,
      within: insideOf(packageRoot, filePath) ?? [],
   };
}

/**
 * Whether a path under the environment directory is a watched package's
 * folder there, or inside it: an older release's link to that package's
 * source, which is watched at its root instead.
 */
export function shadowedByLiveRoot(
   watchPath: string,
   liveRoots: ReadonlyMap<string, string>,
   filePath: string,
): boolean {
   const [first] = insideOf(watchPath, filePath) ?? [];
   return first !== undefined && liveRoots.has(first);
}

/** `filePath`'s segments inside `root`: empty for the root, undefined outside it. */
function insideOf(root: string, filePath: string): string[] | undefined {
   const relative = path.relative(root, filePath);
   if (relative === "") return [];
   if (
      relative === ".." ||
      relative.startsWith(`..${path.sep}`) ||
      path.isAbsolute(relative)
   ) {
      return undefined;
   }
   return relative.split(path.sep);
}

/**
 * Whether the watcher skips a path: anything at the environment root whose
 * name starts with `.`, so nothing under the server's own folders is watched
 * (see watchedPackageOf), and any file that is neither a model, an asset nor
 * one `servesFile` says the package reads (a skill set's file, or a data
 * file an extract's address hashes).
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

/** One announced change: the absolute path, the kind, and the path inside its package. */
export interface WatchedChange {
   path: string;
   kind: "add" | "change" | "unlink";
   /** Relative to the package root, `/`-separated: `public/app.js`, `sales.malloy`. */
   packagePath: string;
}

/**
 * The data of the live-reload `changed` event for one announced change:
 * `{"paths":["public/app.js"]}`. The data-app runtime reloads a page only
 * when a path is the model's or a file the page loaded; a runtime that
 * predates the data reloads on any `changed`, as it always did.
 */
export function liveReloadEventData(change: WatchedChange): string {
   return JSON.stringify({ paths: [change.packagePath] });
}

export class WatchModeController {
   watchingPath: string | null;
   watchingEnvironmentName: string | null;
   watcher: FSWatcher | null = null;
   // Serializes ensureWatching and unwatch: concurrent callers that both
   // close and recreate the watcher would orphan one and leak its OS file
   // handles, and an unwatch beside a setup would be undone by it.
   private setupChain: Promise<void> | null = null;
   /**
    * Per-package change bus, event name `<environmentName>/<packageName>`,
    * feeding the SSE live-reload endpoint. Emits a {@link WatchedChange}.
    */
   public events = new EventEmitter();
   /** How many changes {@link events} has sent per package, by the same key. */
   private changeCounts = new Map<string, number>();

   constructor(
      private environmentStore: PackageLookup & {
         readonly serverRootPath: string;
      },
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
      // Each watched package is watched at its source directory; any other
      // package as a folder under the environment directory.
      const liveRoots = new Map(environment.getLiveRoots());
      const locate = (filePath: string) =>
         locateWatched(watchPath, liveRoots, filePath);
      const loadedPackage = (pkgName: string) =>
         environment
            .getLoadedPackages()
            .find((p) => p.getPackageName() === pkgName);
      // A skill set holds scripts and data of any extension, and its listing
      // is read at load, so a change to a file a skill serves is a reload. The
      // exact answer reads the skill's `.skillignore`, so the per-file filter,
      // which runs for every file the watcher walks and cannot wait, uses the
      // answer by name alone.
      const workflowFileAt = (filePath: string) => {
         const at = locate(filePath);
         if (!at) return undefined;
         const pkg = loadedPackage(at.packageName);
         return pkg === undefined
            ? undefined
            : {
                 packagePath: at.packageRoot,
                 watched: pkg.workflowPaths(),
                 relative: at.within.join("/"),
              };
      };
      // An extract's address hashes the data files it reads inside the
      // package, read once per load, so a save of one (an edit, or a file
      // added under a pattern it reads) is a reload: the build plan and
      // serving then move to its new address together. The columns of any
      // other data file are those that the load read, so a save of one is too.
      const readsAsData = (filePath: string): boolean => {
         const at = locate(filePath);
         const pkg = at && loadedPackage(at.packageName);
         if (!pkg) return false;
         const relative = at.within.join("/");
         return (
            pkg.extractReadsFile(relative) ||
            namesPackageFile(pkg.dataNames, relative)
         );
      };
      const dataNamesOf = (pkgName: string): readonly string[] =>
         loadedPackage(pkgName)?.dataNames ?? [];
      const extractHashedOf = (pkgName: string): readonly string[] =>
         loadedPackage(pkgName)?.extractHashedFiles() ?? [];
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
         loadedPackage(pkgName)?.workflowPaths() ?? [];
      const rootOf = (pkgName: string): string =>
         liveRoots.get(pkgName) ?? path.join(watchPath, pkgName);
      // The per-file filter dropped what a newly declared set holds, and on macOS a save to a file nothing watches raises no directory event.
      const watchDeclared = (pkgName: string, declared: string[]) => {
         if (declared.length === 0) return;
         const roots = declared.map((rel) =>
            path.join(rootOf(pkgName), ...rel.split("/")),
         );
         const dirs = Object.keys(this.watcher?.getWatched() ?? {}).filter(
            (dir) =>
               roots.some(
                  (root) => dir === root || dir.startsWith(root + path.sep),
               ),
         );
         if (dirs.length > 0) this.watcher?.add(dirs);
      };
      this.watcher = chokidar.watch([watchPath, ...liveRoots.values()], {
         ignored: (filePath, stats) =>
            shadowedByLiveRoot(watchPath, liveRoots, filePath) ||
            ignoredByWatch(
               watchPath,
               filePath,
               stats,
               (f) => servesWorkflowFile(f) || readsAsData(f),
            ),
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
            const hashedBefore = new Set(extractHashedOf(pkgName));
            const namesBefore = new Set(dataNamesOf(pkgName));
            await withCompileReason("edit", () =>
               environment.getPackage(parsePackageName(pkgName), true),
            );
            watchDeclared(
               pkgName,
               workflowPathsOf(pkgName).filter((p) => !declaredBefore.has(p)),
            );
            watchDeclared(
               pkgName,
               dataNamesOf(pkgName)
                  .filter((name) => !namesBefore.has(name))
                  .map(folderOfPackageFiles),
            );
            // A data file an extract newly reads was filtered out of the walk.
            const hashedNow = extractHashedOf(pkgName).filter(
               (p) => !hashedBefore.has(p),
            );
            if (hashedNow.length > 0) {
               this.watcher?.add(
                  hashedNow.map((rel) =>
                     path.join(rootOf(pkgName), ...rel.split("/")),
                  ),
               );
            }
            recordPackageReload("watch", "success");
            logger.info(
               `Watch: recompiled package "${pkgName}" in environment "${watchName}"`,
            );
            return true;
         } catch (error) {
            recordPackageReload("watch", "failed");
            logger.error(
               `Watch: failed to recompile package "${pkgName}" in environment "${watchName}"`,
               { error },
            );
            return false;
         }
      });
      const onEvent =
         (kind: "add" | "change" | "unlink") => async (filePath: string) => {
            logger.info(`Watch ${kind}: ${filePath}; environment=${watchName}`);
            // A watched package's file is under its source directory; any
            // other package's under env/<pkg>/. A file at the env root, or
            // under one of the server's own dot-directories, is no package's.
            const at = locate(filePath);
            if (!at) return;
            const pkgName = at.packageName;
            // A watched package deleted since the watcher started: its
            // source directory is still watched, but is no package's now.
            if (liveRoots.has(pkgName) && !environment.isLive(pkgName)) return;

            // Assets need only the live-reload fanout. A model edit signals
            // only once it recompiles, so a transient syntax error doesn't
            // bounce open pages into a compile error or 404.
            const ext = path.extname(filePath).toLowerCase();
            const recompile =
               MODEL_EXTS.has(ext) ||
               readsAsData(filePath) ||
               (await servesWorkflowFileExactly(filePath));
            // The per-file filter does not read `.skillignore`, so a file it rules out can get here.
            if (!recompile && !ASSET_EXTS.has(ext)) return;
            if (recompile) {
               const recompiled = await reloadPackage(pkgName);
               if (!recompiled) return;
            }
            const change: WatchedChange = {
               path: filePath,
               kind,
               packagePath: at.within.join("/"),
            };
            const key = `${watchName}/${pkgName}`;
            this.changeCounts.set(key, this.changeCount(key) + 1);
            this.events.emit(key, change);
         };
      this.watcher.on("add", onEvent("add"));
      this.watcher.on("change", onEvent("change"));
      this.watcher.on("unlink", onEvent("unlink"));
   }

   /**
    * How many changes the package `<environmentName>/<packageName>` has sent
    * since this process started. The live-reload stream sends it on `hello`,
    * so a page that reconnects can tell a change happened while it was away.
    */
   public changeCount(key: string): number {
      return this.changeCounts.get(key) ?? 0;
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
      // On the setup chain, after any setup in flight: one still resolving
      // its environment would otherwise start a watcher after this returned.
      const run = (this.setupChain ?? Promise.resolve())
         .catch(() => {})
         .then(async () => {
            if (this.watcher) {
               await this.watcher.close();
               this.watcher = null;
            }
            this.watchingPath = null;
            this.watchingEnvironmentName = null;
         });
      this.setupChain = run;
      await run;
   }
}
