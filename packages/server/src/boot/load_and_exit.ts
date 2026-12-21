// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * "Load, report, exit": the one-shot modes server.ts runs instead of the
 * server. Each loads the config as written into a fresh temporary server
 * root with no listener, hands the loaded store to its own report, and
 * returns an exit code; the root is removed however the run ends.
 *
 * What a mode supplies: the prefix its temporary roots are named by, the
 * stderr line it prints when it is interrupted or crashes, and its body.
 * Check mode (`check.ts`) is the first; a mode that compiles a package into
 * a bundle reuses the same seam.
 */

import fs from "fs";
import os from "os";
import path from "path";
import { logger } from "../logger";
import { Settings } from "../settings";
import type { EnvironmentStore } from "../service/server_root/environment_store";

/** What a one-shot mode supplies to {@link withTemporaryLoad}. */
export interface TemporaryLoadMode {
   /** The mode as a message names it, such as `Check mode`. */
   name: string;
   /**
    * The temporary root's name prefix, ending in `-`. A root is named
    * `<prefix><pid>-…`, so a later run sweeps the ones whose process died.
    */
   prefix: string;
   /** The stderr line printed when the run is interrupted or crashes. */
   errorLine(message: string): string;
   /** The exit code for a crash (an uncaught exception). */
   crashCode: number;
}

/**
 * The settings a one-shot mode loads under: the startup's, with the server
 * root moved to `root` (a fresh temporary directory), the config pinned to
 * the file the startup found, and nothing that would read state or touch the
 * source (the bundled default, `--init`, watch mode) on. The catalog
 * is the temporary root's own publisher.db, never a Postgres catalog the
 * startup names (`store.postgresUrl`): that is a running server's state.
 */
export function pinnedLoadSettings(
   loaded: Settings,
   root: string,
   configPath: string,
   /** More settings the mode pins (a test run's fixture connections need setupSQL). */
   extra: Record<string, unknown> = {},
): Settings {
   const data = loaded.toWorkerData();
   const pinned: Record<string, unknown> = {
      root,
      config: configPath,
      useBundledDefault: false,
      initializeStorage: false,
      watchEnvironments: [],
      ...extra,
      "store.backend": "duckdb",
      "store.postgresUrl": undefined,
   };
   return Settings.fromWorkerData({
      ...data,
      slots: data.slots.map(([key, slot]) =>
         key in pinned
            ? [
                 key,
                 {
                    value: pinned[key],
                    source: { kind: "default" },
                    shadowed: [],
                 },
              ]
            : [key, slot],
      ),
   });
}

/** Whether `pid` names a live process (one this user may signal or not). */
function alive(pid: number): boolean {
   try {
      process.kill(pid, 0);
      return true;
   } catch (error) {
      return (error as NodeJS.ErrnoException).code === "EPERM";
   }
}

/**
 * Remove the temporary roots of earlier runs whose process is gone, a
 * SIGKILL or a power cut having skipped their cleanup. A root is named
 * `<prefix><pid>-…`, so one whose pid is alive is left alone.
 */
export function sweepStaleRoots(
   prefix: string,
   dir: string = os.tmpdir(),
): string[] {
   const removed: string[] = [];
   let names: string[];
   try {
      names = fs.readdirSync(dir);
   } catch {
      return removed;
   }
   for (const name of names) {
      if (!name.startsWith(prefix)) continue;
      const match = /^(\d+)-/.exec(name.slice(prefix.length));
      if (!match) continue;
      const pid = Number(match[1]);
      if (pid === process.pid || alive(pid)) continue;
      try {
         fs.rmSync(path.join(dir, name), { recursive: true, force: true });
         removed.push(name);
      } catch {
         // Another sweep got there first, or it is not ours to remove.
      }
   }
   return removed;
}

const EXIT_SIGNALS = { SIGHUP: 1, SIGINT: 2, SIGTERM: 15 } as const;

/**
 * Remove the root `root()` names however the run ends: on SIGHUP, SIGINT or
 * SIGTERM it is removed synchronously and the process exits 128 + the
 * signal's number, as a shell reports it; on an uncaught exception it is
 * removed and the process exits with the mode's crash code. On any other exit
 * it is removed too. Install it BEFORE the root is created, with `root()`
 * answering undefined until then, so a signal in between still exits 128 + n
 * rather than killing the process unhandled. Returns the uninstaller for the
 * normal path, which removes the root itself.
 */
export function guardTempRoot(
   root: () => string | undefined,
   mode: Pick<TemporaryLoadMode, "name" | "errorLine" | "crashCode">,
): () => void {
   const remove = () => {
      const dir = root();
      if (dir === undefined) return;
      try {
         fs.rmSync(dir, { recursive: true, force: true });
      } catch {
         // Exiting either way; the next run's sweep removes what is left.
      }
   };
   const fail = (reason: string, code: number) => {
      remove();
      try {
         process.stderr.write(mode.errorLine(reason));
      } catch {
         // stderr may be gone with the terminal.
      }
      process.exit(code);
   };
   const handlers = Object.entries(EXIT_SIGNALS).map(
      ([signal, number]) =>
         [
            signal as NodeJS.Signals,
            () => fail(`Interrupted by ${signal}.`, 128 + number),
         ] as const,
   );
   const onCrash = (error: unknown) =>
      fail(
         `${mode.name} crashed: ${error instanceof Error ? error.message : String(error)}`,
         mode.crashCode,
      );
   for (const [signal, handler] of handlers) process.on(signal, handler);
   // Only a synchronous throw is fatal. A stray rejection (a driver's,
   // say) is left to process_safety's backstop, which logs it, rather than
   // turned into a flaky exit.
   process.on("uncaughtException", onCrash);
   process.on("exit", remove);
   return () => {
      for (const [signal, handler] of handlers) process.off(signal, handler);
      process.off("uncaughtException", onCrash);
      process.off("exit", remove);
   };
}

/**
 * Load the config at `configPath` into a fresh temporary server root with
 * no listener, run `body` over the loaded store, and remove the root. The
 * body's result is returned; a throw (storage that would not open, say)
 * propagates for the mode to report as "could not run".
 */
export async function withTemporaryLoad<T>(
   loaded: Settings,
   configPath: string,
   mode: TemporaryLoadMode,
   body: (store: EnvironmentStore, root: string) => Promise<T>,
   options: {
      /**
       * Runs once the temporary root exists, before anything loads: writes
       * what the load reads (a test run's fixture databases and its config),
       * and returns the config to load in place of `configPath`.
       */
      prepare?: (root: string) => Promise<string | undefined>;
      /** Settings the mode pins beside the root and config. */
      pins?: Record<string, unknown>;
      /**
       * False when the load reads fixtures, not the warehouse: no version
       * captures an inferred contract from them (docs/inputs.md, §2).
       */
      captureContracts?: boolean;
   } = {},
): Promise<T> {
   let root: string | undefined;
   // Guarded before the root exists, so no signal finds it unguarded.
   const unguard = guardTempRoot(() => root, mode);
   try {
      sweepStaleRoots(mode.prefix);
      root = fs.mkdtempSync(
         path.join(os.tmpdir(), `${mode.prefix}${process.pid}-`),
      );
      const prepared = (await options.prepare?.(root)) ?? configPath;
      Settings.install(
         pinnedLoadSettings(loaded, root, prepared, options.pins),
      );
      const { prepareBoot } = await import("./main_server");
      const { assertDuckDBResourceConfig } = await import("../config");
      const { EnvironmentStore } = await import(
         "../service/server_root/environment_store"
      );
      prepareBoot();
      assertDuckDBResourceConfig();
      return await body(
         new EnvironmentStore(
            root,
            options.captureContracts === false
               ? { captureContracts: false }
               : {},
         ),
         root,
      );
   } finally {
      try {
         const { getPackageLoadPool } = await import(
            "../service/package/load/package_load_pool"
         );
         await getPackageLoadPool().shutdown();
      } catch {
         // The process exits next either way.
      }
      unguard();
      if (root !== undefined) {
         try {
            fs.rmSync(root, { recursive: true, force: true });
         } catch (error) {
            logger.warn(`Could not remove the temporary root ${root}`, {
               error: error instanceof Error ? error.message : String(error),
            });
         }
      }
   }
}
