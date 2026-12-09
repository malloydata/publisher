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
 * - `logs.enabled` off: no environment, no store, nothing written.
 * - `--init` deletes `publisher_data/`, the store's file with it.
 * - frozen config: still set up (the server, not the config, owns it), and
 *   every API write to it is refused, frozen or not.
 * - watch mode: never watched; its packages are the server's own.
 * - `--check`: not set up. A check covers the packages the config names;
 *   the bundled package is the server's own, and its specs compile it.
 * - a configured environment named `logs`: the config wins. The built-in
 *   environment is not set up, nothing is stored, and a warning says how to
 *   get it back. Refusing the boot instead would break a config that worked.
 */

import * as fs from "fs";
import * as path from "path";
import { fileURLToPath } from "url";
import type { components } from "../../api";
import { environmentResource } from "../../api_resource";
import { PUBLISHER_DATA_DIR } from "../../constants";
import { FrozenConfigError } from "../../errors";
import { logger } from "../../logger";
import { safeJoinUnderRoot } from "../../path_safety";
import { settings } from "../../settings";
import { registerPublisherOwnedDuckDBFile } from "../connection_config";
import type { Environment } from "../environment";
import { LocalSink, type SqlRunner } from "./local_sink";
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
   addEnvironmentToDatabase(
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

/** A write the built-in environment refuses: 403, as a frozen config's writes are. */
export class BuiltinEnvironmentError extends FrozenConfigError {
   constructor(action: string) {
      super(
         `The '${LOGS_ENVIRONMENT}' environment is built into Publisher and cannot be changed: ${action} is refused. ` +
            `Its store is written only by the server; read it through the '${LOGS_ENVIRONMENT}' package.`,
      );
      this.name = "BuiltinEnvironmentError";
   }
}

/** Set once the built-in environment is serving: off when logs are off, or a configured environment took the name. */
let builtinServing = false;

/** Whether `environmentName` names the built-in environment, and it is serving. */
export function isBuiltinEnvironment(
   environmentName: string | undefined,
): boolean {
   return environmentName === LOGS_ENVIRONMENT && builtinServing;
}

/** The warning when a configured environment has the built-in one's name. */
export function builtinNameTakenWarning(): string {
   return (
      `publisher.config.json declares an environment named '${LOGS_ENVIRONMENT}', so the built-in logs environment is off and no events are stored. ` +
      `Fix: rename that environment to get the logs store back, or set PUBLISHER_LOGS_ENABLED=false to silence this warning.`
   );
}

/** Refuse `action` (a write, or raw SQL) when it targets the built-in environment. */
export function assertNotBuiltinEnvironment(
   environmentName: string | undefined,
   action: string,
): void {
   if (isBuiltinEnvironment(environmentName)) {
      throw new BuiltinEnvironmentError(action);
   }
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
         logger.error("Logs store prune failed", {
            error: error instanceof Error ? error.message : String(error),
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
): Promise<void> {
   if (!settings.get("logs.enabled") || settings.get("check")) return;
   const environmentPath = safeJoinUnderRoot(
      serverRootPath,
      PUBLISHER_DATA_DIR,
      LOGS_ENVIRONMENT,
   );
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
   // Its tables exist before any package compiles against them.
   const connection = await environment.getMalloyConnection(LOGS_CONNECTION);
   const sink = await LocalSink.open(connection as unknown as SqlRunner);
   await logStoreExporter().attach(sink);
   const retention = startRetention(sink);
   // Never cleared once set, so the name stays reserved for this boot even
   // if the setup below throws. Freeing it would let a POST create a `logs`
   // environment that the next boot skips (it sets this one up instead).
   builtinServing = true;
   try {
      for (const pkg of BUILTIN_PACKAGES) {
         await mountBuiltinPackage(store, environment, environmentPath, pkg);
      }
      // Loads and records the registered packages. Not addPackageToDatabase:
      // that looks the environment up through the store, which waits for the
      // very initialization this runs inside.
      await store.addEnvironmentToDatabase(environment, { syncPath: "boot" });
   } catch (error) {
      // The caller unloads the environment and closes its connection, so
      // stop writing to it. Later rows are held, up to MAX_HELD_ROWS.
      logStoreExporter().detach();
      retention.stop();
      throw error;
   }
}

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
   await fs.promises.cp(
      pkg.directory,
      safeJoinUnderRoot(environmentPath, pkg.name),
      { recursive: true },
   );
   environment.registerConfiguredPackage(pkg.name);
}
