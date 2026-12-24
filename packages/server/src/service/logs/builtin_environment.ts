// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The built-in `logs` environment: the logs store's `logs` connection and the
 * packages bundled with the server that read it. It comes from neither
 * publisher.config.json nor publisher.db: it is set up afresh on every boot,
 * after the configured environments, so a server upgrade serves the package
 * that matches its store. Its rows in publisher.db are kept in step by the
 * same add path every environment takes, and are never restored from.
 *
 * The decided behaviour:
 * - `logs.enabled` off (the default): no environment, no store, nothing
 *   written. A row an earlier boot stored for it is skipped, not restored.
 * - `--init` deletes `publisher_data/`, the store's file with it.
 * - frozen config: still set up (the server, not the config, owns it), and
 *   every API write to it is refused, frozen or not.
 * - watch mode: never watched; its packages are the server's own.
 * - `--check`: not set up. A check covers the packages the config names;
 *   the bundled package is the server's own, and its specs compile it.
 * - a configured environment named `logs` (in any case, since `Logs` shares
 *   its directory on macOS and Windows): the config wins. The built-in
 *   environment is not set up, nothing is stored, and a warning says how to
 *   get it back. Refusing the boot instead would break a config that worked.
 * - an environment named `logs` that someone created over the API before
 *   this release: the same. Its directory has no {@link BUILTIN_MARKER}, so
 *   it is the user's, restored as before and never written to.
 */

import * as fs from "fs";
import * as path from "path";
import { fileURLToPath } from "url";
import type { components } from "../../api";
import { environmentResource } from "../core/api_resource";
import { PUBLISHER_DATA_DIR } from "../../constants";
import { errorCodeOf } from "../../error_code";
import { BuiltinEnvironmentError, FrozenConfigError } from "../../errors";
import { logger } from "../../logger";
import { safeJoinUnderRoot } from "../../path_safety";
import { settings } from "../../settings";
import { registerPublisherOwnedDuckDBFile } from "../connections/connection_config";
import type { Environment } from "../environment/environment";
import { LocalSink, lookedUpEachTime, type SqlRunner } from "./local_sink";
import type { LogSink } from "./log_store";
import { logStoreExporter } from "./log_store_exporter";

type ApiConnection = components["schemas"]["Connection"];
type ApiEnvironment = components["schemas"]["Environment"];

/**
 * What setting the environment up needs of the environment store, which
 * calls it: declared here so this module is not typed against its caller.
 */
export interface BuiltinEnvironmentHost {
   addEnvironment(
      environment: ApiEnvironment,
      skipInitialization: boolean,
   ): Promise<Environment>;
   writeEnvironmentRows(
      environment: Environment,
      options: { syncPath: "boot" },
   ): Promise<void>;
   deletePackageFromDatabase(
      environmentName: string,
      packageName: string,
   ): Promise<unknown>;
}

/** The built-in environment's name. While it is served, no other environment may take it. */
export const LOGS_ENVIRONMENT = "logs";

/**
 * Whether `name` is the built-in environment's name, ignoring case: `Logs`
 * and `logs` share one directory on a case-insensitive file system.
 */
export function takesBuiltinName(name: unknown): boolean {
   // A request body's name is unchecked here, so a non-string reaches the name check after this one.
   return typeof name === "string" && name.toLowerCase() === LOGS_ENVIRONMENT;
}

/**
 * The file the built-in environment writes in its directory, first thing on
 * every setup. Its presence is how a later boot tells the server's own
 * directory (and its stored row) from an environment a user named `logs`.
 */
export const BUILTIN_MARKER = ".publisher-builtin";

/**
 * Who owns the environment directory at `directory`: nobody (it does not
 * exist), the built-in environment (it holds the marker), or someone else.
 * An existing directory without the marker is someone else's even when
 * empty: a user's `logs` environment with no packages has one. Throws when
 * the directory cannot be read for another reason (a permission, say): a
 * directory that may be someone else's is never taken over.
 */
export async function builtinDirectoryOwner(
   directory: string,
): Promise<"none" | "builtin" | "other"> {
   let entries: string[];
   try {
      entries = await fs.promises.readdir(directory);
   } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      if (code === "ENOENT") return "none";
      throw error;
   }
   return entries.includes(BUILTIN_MARKER) ? "builtin" : "other";
}

/**
 * Turn a directory the built-in environment owned into a plain one, for a
 * configured environment that takes the name: the marker and the bundled
 * package copies go, and the store's file stays.
 */
export async function releaseBuiltinDirectory(
   directory: string,
): Promise<void> {
   for (const pkg of BUILTIN_PACKAGES) {
      await fs.promises.rm(safeJoinUnderRoot(directory, pkg.name), {
         recursive: true,
         force: true,
      });
   }
   await fs.promises.rm(path.join(directory, BUILTIN_MARKER), { force: true });
}

/** Its DuckDB connection, the logs store, which every package in it reads. */
export const LOGS_CONNECTION = "logs";

/**
 * A package the server bundles into the built-in environment. A second one
 * (one reading other schemas of the same store) is one more entry.
 */
interface BuiltinPackage {
   name: string;
   /** The directory holding its publisher.json and models. */
   directory: string;
   enabled: () => boolean;
}

/**
 * Where the bundled packages are: beside the bundle in `dist/`, and beside
 * this server's sources in `src/` for a run from source. Resolved from this
 * module's own location, as config.ts resolves the bundled default config.
 */
function bundledPackageDirectory(name: string): string {
   const here = path.dirname(fileURLToPath(import.meta.url));
   // dist/server.mjs inlines this module, so `here` is dist/; from source
   // it is src/service/logs/.
   const candidates = [
      path.join(here, name),
      path.join(here, "..", "..", name),
   ];
   return (
      candidates.find((dir) =>
         fs.existsSync(path.join(dir, "publisher.json")),
      ) ?? candidates[0]
   );
}

export const BUILTIN_PACKAGES: readonly BuiltinPackage[] = [
   {
      name: "logs",
      directory: bundledPackageDirectory("logs-package"),
      enabled: () => settings.get("logs.package.enabled"),
   },
];

/** The `logs` connection: a DuckDB file of the environment's own, with no setup. */
export function logsConnection(): ApiConnection {
   return {
      name: LOGS_CONNECTION,
      type: "duckdb",
      duckdbConnection: {},
   } as ApiConnection;
}

/** Set once the built-in environment is serving: off when logs are off, or a configured environment took the name. */
let builtinServing = false;

/**
 * Whether `environmentName` names the built-in environment, and it is
 * serving. Decided during boot: a caller that may run before boot finishes
 * awaits the store's initialization first, as {@link refuseBuiltinEnvironment}
 * does.
 */
export function isBuiltinEnvironment(
   environmentName: string | undefined,
): boolean {
   return builtinServing && takesBuiltinName(environmentName);
}

/** The warning when another environment has the built-in one's name. */
export function builtinNameTakenWarning(
   by: "config" | "stored" | "stored_without_directory" | "directory",
): string {
   const who = {
      config: `publisher.config.json declares an environment named '${LOGS_ENVIRONMENT}'`,
      stored: `an environment named '${LOGS_ENVIRONMENT}' was created over the API`,
      stored_without_directory: `an environment named '${LOGS_ENVIRONMENT}' is stored but its directory publisher_data/${LOGS_ENVIRONMENT} is gone, so Publisher cannot tell it was the built-in one`,
      directory: `the directory publisher_data/${LOGS_ENVIRONMENT} exists and Publisher did not create it`,
   }[by];
   return (
      `${who}, so the built-in logs environment is off and no events are stored. ` +
      `Fix: rename or remove that environment to get the logs store back, or unset PUBLISHER_LOGS_ENABLED to silence this warning.`
   );
}

/** What the write checks need of the environment store. */
export interface WriteCheckHost {
   readonly publisherConfigIsFrozen: boolean;
   /** Settles when boot has finished; absent on a store that has none. */
   readonly finishedInitialization?: Promise<unknown>;
}

/**
 * Refuse `action` (a write, or raw SQL) on the built-in environment. Waits
 * for boot first: whether the built-in environment serves is decided there,
 * and a request that arrives before must not slip past the check.
 */
export async function refuseBuiltinEnvironment(
   host: WriteCheckHost,
   environmentName: string | undefined,
   action: string,
): Promise<void> {
   await host.finishedInitialization;
   if (isBuiltinEnvironment(environmentName)) {
      throw new BuiltinEnvironmentError(LOGS_ENVIRONMENT, action);
   }
}

/**
 * The one check every API write to an environment makes: refused on a frozen
 * config, then refused on the built-in environment. The frozen refusal comes
 * first and waits for nothing, so a write during a slow or failed boot is
 * refused at once (environment_store_frozen_boot.spec.ts). `frozenMessage`
 * replaces its default message.
 */
export async function assertEnvironmentWritable(
   host: WriteCheckHost,
   environmentName: string | undefined,
   action: string,
   frozenMessage?: string,
): Promise<void> {
   if (host.publisherConfigIsFrozen) {
      throw new FrozenConfigError(frozenMessage);
   }
   await refuseBuiltinEnvironment(host, environmentName, action);
}

const RETENTION_INTERVAL_MS = 6 * 60 * 60 * 1000;
let retentionTimer: ReturnType<typeof setInterval> | undefined;

/**
 * Delete Publisher's own rows older than `logs.retentionDays`, now and every
 * `intervalMs` (six hours). Returns the first prune, and what stops the timer.
 * One timer per process: a second call replaces the first.
 */
export function startRetention(
   sink: LogSink,
   intervalMs = RETENTION_INTERVAL_MS,
): { first: Promise<void>; stop: () => void } {
   const prune = async () => {
      const days = settings.get("logs.retentionDays");
      try {
         const deleted = await sink.prune(
            new Date(Date.now() - days * 24 * 60 * 60 * 1000),
         );
         if (deleted > 0) {
            logger.info("Logs store pruned", { deleted, retentionDays: days });
         }
      } catch (error) {
         // The code only: a DuckDB message can quote a stored value.
         logger.error("Logs store prune failed", {
            code: errorCodeOf(error),
         });
      }
   };
   if (retentionTimer) clearInterval(retentionTimer);
   const timer = setInterval(() => void prune(), intervalMs);
   timer.unref?.();
   retentionTimer = timer;
   return {
      first: prune(),
      stop: () => {
         clearInterval(timer);
         if (retentionTimer === timer) retentionTimer = undefined;
      },
   };
}

/** Stop the retention timer, if one runs: at shutdown, before connections close. */
export function stopRetention(): void {
   if (retentionTimer) clearInterval(retentionTimer);
   retentionTimer = undefined;
}

/**
 * Tell the exporter no store opens in this process, so it drops rows rather
 * than holding them. Every path that does not set the environment up calls it.
 */
export function noLogsStore(): void {
   logStoreExporter().discard();
}

/**
 * Set up the built-in environment, open the store and give it to the
 * exporter, then load each enabled bundled package. Called by the
 * environment store once the configured environments are in; it records a
 * throw as the environment's load error. A package that does not load is
 * that package's load error, and the store is still written.
 */
export async function setUpLogsEnvironment(
   store: BuiltinEnvironmentHost,
   serverRootPath: string,
): Promise<"serving" | "directory_taken"> {
   const environmentPath = safeJoinUnderRoot(
      serverRootPath,
      PUBLISHER_DATA_DIR,
      LOGS_ENVIRONMENT,
   );
   // A directory the server did not create is never removed or reused.
   if ((await builtinDirectoryOwner(environmentPath)) === "other") {
      return "directory_taken";
   }
   await fs.promises.mkdir(environmentPath, { recursive: true });
   await fs.promises.writeFile(path.join(environmentPath, BUILTIN_MARKER), "");
   registerPublisherOwnedDuckDBFile(
      path.join(environmentPath, `${LOGS_CONNECTION}.duckdb`),
   );
   // The copies an earlier boot placed go first, so nothing loads one before
   // it is replaced with this server's.
   for (const pkg of BUILTIN_PACKAGES) {
      await fs.promises.rm(safeJoinUnderRoot(environmentPath, pkg.name), {
         recursive: true,
         force: true,
      });
   }
   const environment = await store.addEnvironment(
      {
         name: LOGS_ENVIRONMENT,
         resource: environmentResource(LOGS_ENVIRONMENT),
         connections: [logsConnection()],
      },
      true,
   );
   // Never cleared once set, so the name stays reserved for this boot even
   // if the setup below throws: a POST must not create a `logs` environment
   // in the directory this one holds.
   builtinServing = true;
   let retention: { stop: () => void } | undefined;
   try {
      // Its tables exist before any package compiles against them.
      const sink = await LocalSink.open(
         lookedUpEachTime(
            async () =>
               (await environment.getMalloyConnection(
                  LOGS_CONNECTION,
               )) as unknown as SqlRunner,
         ),
      );
      await logStoreExporter().attach(sink);
      retention = startRetention(sink);
      for (const pkg of BUILTIN_PACKAGES) {
         await mountBuiltinPackage(store, environment, environmentPath, pkg);
      }
      // Loads and records the registered packages. Not addPackageToDatabase:
      // that looks the environment up through the store, which waits for the
      // very initialization this runs inside.
      await store.writeEnvironmentRows(environment, { syncPath: "boot" });
   } catch (error) {
      // The caller unloads the environment and closes its connection, so
      // nothing writes to it or prunes it again.
      noLogsStore();
      retention?.stop();
      throw error;
   }
   return "serving";
}

/**
 * Copy one bundled package into the environment and register it. A copy
 * that fails is that package's load error: its partial copy goes, and the
 * store is still written.
 */
async function mountBuiltinPackage(
   store: BuiltinEnvironmentHost,
   environment: Environment,
   environmentPath: string,
   pkg: BuiltinPackage,
): Promise<void> {
   if (!pkg.enabled()) {
      // Turned off since an earlier boot: its row goes too.
      await store.deletePackageFromDatabase(LOGS_ENVIRONMENT, pkg.name);
      return;
   }
   const target = safeJoinUnderRoot(environmentPath, pkg.name);
   try {
      await fs.promises.cp(pkg.directory, target, { recursive: true });
   } catch (error) {
      await fs.promises
         .rm(target, { recursive: true, force: true })
         .catch((cleanup: unknown) =>
            logger.warn(
               "Partial copy of the bundled logs package not removed",
               {
                  package: pkg.name,
                  code: errorCodeOf(cleanup),
               },
            ),
         );
      const message = error instanceof Error ? error.message : String(error);
      logger.error(
         "Bundled logs package not copied; the store is still written",
         {
            package: pkg.name,
            code: errorCodeOf(error),
         },
      );
      environment.recordPackageAddFailure(
         pkg.name,
         `The bundled '${pkg.name}' package could not be copied from ${pkg.directory}: ${message}`,
      );
      return;
   }
   environment.registerConfiguredPackage(pkg.name);
}
