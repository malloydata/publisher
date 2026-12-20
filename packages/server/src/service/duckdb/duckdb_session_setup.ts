// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What every Publisher-owned DuckDB session is set up with before it runs a
 * statement of its own: its resource limits, its extension-management pins,
 * the extensions it installs and loads, the string-literal and secret-name
 * escaping its attach statements are built with, and the rows its reads return.
 *
 * A leaf: it imports no connection module, so the connection-type registry
 * (service/connections/types/) and connection.ts can both use it.
 */

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import {
   getDuckDBBulkDeallocationFlushThreshold,
   getDuckDBDestinationCacheValidation,
   getDuckDBDestinationMemoryLimit,
   getDuckDBDestinationThreads,
   getDuckDBMemoryLimit,
   getDuckDBTempDirectory,
   getExtensionFetchPolicy,
} from "../../config";
import { logger } from "../../logger";
import { duckDBErrorLogFields } from "../../duckdb_fatal";
import { isStorageDestinationConnection } from "./duckdb_instance_sharing";
import { recordDuckDBInstanceMemoryLimit } from "./duckdb_instance_caps";
import {
   clearAmbientS3Settings,
   duckDBInstanceOf,
   runExclusiveOnDuckDBInstance,
   isConfigurationFrozen,
} from "./duckdb_lockdown";

// Sessions whose extension PRAGMAs are already pinned, so the lookup funnel
// (run on every resolve) issues the SETs once per connection. The DuckLake
// tier pins with `alwaysDisableAutoinstall` inside its attach, before the
// funnel sees the connection, so the stronger setting is recorded first and
// never re-evaluated down to policy.
const extensionSessionPinned = new WeakSet<Connection>();

/**
 * Sessions that already carry their resource limits, mapped to their spill
 * directory, so the SETs are not re-issued while a caller that owns a
 * directory can still re-point one set from the global default.
 */
const sessionLimitsApplied = new WeakMap<
   DuckDBConnection,
   string | undefined
>();

/**
 * The thread count set on each storage destination's instance
 * (`duckdb.destinationThreads`), by native instance, so every session of the
 * destination's pool, which joins the instance after it is locked and sets
 * nothing itself, reads the one value.
 */
const destinationThreadsOn = new WeakMap<object, number>();

/** Whether a refused `allocator_bulk_deallocation_flush_threshold` has been warned about: once a process. */
let flushThresholdRefusalWarned = false;

/**
 * The thread count {@link applySessionResourceLimits} set on the instance
 * `connection` is on, when it is a storage destination's and
 * `duckdb.destinationThreads` is set; undefined otherwise, where the
 * instance runs the pool it opened with.
 *
 * Never throws: the statement gate calls it while it holds a session, where
 * a throw would leave the session locked, and the instance lookup reads
 * db-duckdb internals that a release can reshape. Undefined then.
 */
export function destinationThreadsOf(connection: unknown): number | undefined {
   try {
      const instance = duckDBInstanceOf(connection);
      return instance === undefined
         ? undefined
         : destinationThreadsOn.get(instance);
   } catch {
      return undefined;
   }
}

/**
 * Bound ONE DuckDB session's memory, and name where it spills.
 *
 * Every Publisher-owned session gets this: DuckDB sizes `memory_limit` per
 * INSTANCE from the container, and Publisher runs several in one process, so
 * unbounded they overcommit in SUM and the kernel kills the process. The
 * limit is the operator's, or one derived from the memory ceiling (see
 * {@link getDuckDBMemoryLimit}); the spill directory is opt-in.
 *
 * `tempDirectory` is a directory the session owns (a build's disposable
 * working directory), so its spill cannot outlive or collide with another
 * build. It overrides the configured default even when that default was
 * already applied, because an attach may carry the session through the funnel
 * first, without knowing the caller's directory.
 *
 * A storage destination's session (its isolation scope's owner is
 * `destination`) takes the destination's own values instead: its memory
 * limit, and when set its thread count and external file cache validation.
 * Its first session sets them on the instance before the lock, and every
 * later member of its pool shares them.
 *
 * Failures are not swallowed: a rejected value is an operator error in a
 * resource bound, and continuing would run unbounded while config says
 * otherwise. The one exception is the allocator's flush threshold, which
 * bounds nothing DuckDB enforces: a session that refuses it is warned about
 * once and opens with DuckDB's default.
 */
export async function applySessionResourceLimits(
   connection: DuckDBConnection,
   { tempDirectory }: { tempDirectory?: string } = {},
): Promise<void> {
   // A locked instance (duckdb_lockdown.ts) takes no SET: Malloy's locked
   // tiers carry the memory limit and temp directory as options, and a
   // networked instance was bounded before its lock.
   if (isConfigurationFrozen(connection)) return;
   const destination = isStorageDestinationConnection(connection);
   const memoryLimit = destination
      ? getDuckDBDestinationMemoryLimit()
      : getDuckDBMemoryLimit();
   // A connection whose options name a temp directory keeps the one its
   // instance opened with (a networked instance's own spill directory,
   // duckdb_lockdown.ts openTimeLockdownOptions), unless the session names one.
   const ownTemp = (
      connection as unknown as { normalized?: { tempDirectory?: string } }
   ).normalized?.tempDirectory;
   const temp =
      tempDirectory ?? (ownTemp ? undefined : getDuckDBTempDirectory());
   if (sessionLimitsApplied.has(connection)) {
      const applied = sessionLimitsApplied.get(connection);
      // Only a session-owned directory revises an earlier decision; the memory
      // bound is the same either way.
      if (tempDirectory === undefined || tempDirectory === applied) {
         return;
      }
      await connection.runSQL(
         `SET temp_directory = '${escapeSQL(tempDirectory)}'`,
      );
      sessionLimitsApplied.set(connection, tempDirectory);
      return;
   }
   if (temp !== undefined) {
      // Before `memory_limit`: a limit low enough to force spill must never be in
      // effect while the directory is still DuckDB's default.
      await connection.runSQL(`SET temp_directory = '${escapeSQL(temp)}'`);
   }
   if (memoryLimit !== undefined) {
      // In the instance's exclusive lane, which a memory squeeze holds from
      // reading the limit to restoring it, so the squeeze never restores the
      // old limit over this one.
      // Opened first, so the lane is keyed on its instance, which a squeeze's
      // lane is (a stub with no share key never opens one).
      if (
         typeof (connection as unknown as { shareKey?: unknown }).shareKey ===
            "string" &&
         duckDBInstanceOf(connection) === undefined
      ) {
         await connection.runSQL("SELECT 1");
      }
      await runExclusiveOnDuckDBInstance(connection, async () => {
         await connection.runSQL(
            `SET memory_limit = '${escapeSQL(memoryLimit)}'`,
         );
         // The instance's cap from now on, over any its setupSQL set before.
         recordDuckDBInstanceMemoryLimit(
            duckDBInstanceOf(connection),
            memoryLimit,
         );
      });
   }
   // memory_limit bounds what DuckDB holds, not what its allocator keeps after
   // a free. On Linux that memory goes back to the system only when a worker
   // thread idles (a one-thread session has none) or one release passes this
   // threshold, so without it the process grows statement by statement past
   // the limit until the kernel kills it (see docs/performance.md). Unlike
   // memory_limit it bounds nothing DuckDB enforces, so a session that refuses
   // it still opens, as it did before the setting existed. A connection Malloy
   // locks as it opens (a package sandbox, or an environment connection with
   // setupSQL and no attached database) returned above: it took this value,
   // and the memory limit, as instance options when it opened
   // (duckdb_instance_sharing.ts, withInstanceMemoryBounds).
   try {
      await connection.runSQL(
         `SET allocator_bulk_deallocation_flush_threshold = '${escapeSQL(getDuckDBBulkDeallocationFlushThreshold())}'`,
      );
   } catch (error) {
      if (!flushThresholdRefusalWarned) {
         flushThresholdRefusalWarned = true;
         logger.warn(
            "A DuckDB session refused allocator_bulk_deallocation_flush_threshold; it returns freed memory only at DuckDB's default, and this is not logged again",
            duckDBErrorLogFields(error),
         );
      }
   }
   const threads = destination ? getDuckDBDestinationThreads() : undefined;
   const cacheValidation = destination
      ? getDuckDBDestinationCacheValidation()
      : undefined;
   if (threads !== undefined) {
      // Validated as an integer by the settings registry.
      await connection.runSQL(`SET threads = ${Number(threads)}`);
      const instance = duckDBInstanceOf(connection);
      if (instance !== undefined) {
         destinationThreadsOn.set(instance, Number(threads));
      }
   }
   if (cacheValidation !== undefined) {
      // One of the registry's fixed values, never caller text.
      await connection.runSQL(
         `SET validate_external_file_cache = '${cacheValidation}'`,
      );
   }
   sessionLimitsApplied.set(connection, temp);
   logger.debug("Applied DuckDB session resource limits", {
      memoryLimit: memoryLimit ?? "<duckdb default>",
      tempDirectory: temp ?? "<duckdb default>",
      ...(destination
         ? {
              storageDestination: true,
              threads: threads ?? "<instance default>",
              validateExternalFileCache: cacheValidation ?? "<duckdb default>",
           }
         : {}),
   });
}

/**
 * Pin the extension-management PRAGMAs on a Publisher-owned DuckDB session.
 * Publisher installs what it needs explicitly ({@link installAndLoadExtension}),
 * so DuckDB's implicit auto-install is never needed.
 *
 * Auto-load stays on so locally-present extensions lazy-load. Implicit
 * auto-install is turned off when `alwaysDisableAutoinstall` is set (the
 * DuckLake tier needs only its curated set) or under
 * `EXTENSION_FETCH_POLICY=local-only` (air-gapped: no session may reach the
 * network). Under `on-demand` a generic session keeps DuckDB's defaults.
 *
 * Called for every Publisher-owned session (lookup funnel, package sandbox,
 * attach entry points). A failed SET under `local-only` fails closed (throws),
 * since that mode promises no network access; otherwise the pin is
 * defense-in-depth, so it logs and continues.
 */
export async function applyExtensionSessionSettings(
   connection: DuckDBConnection,
   {
      alwaysDisableAutoinstall = false,
   }: { alwaysDisableAutoinstall?: boolean } = {},
): Promise<void> {
   // Before the early return below: every Publisher-owned session reaches this
   // funnel, so this is where "every session is bounded" is enforced.
   await applySessionResourceLimits(connection);
   const policy = getExtensionFetchPolicy();
   const disableAutoinstall =
      alwaysDisableAutoinstall || policy === "local-only";
   if (!disableAutoinstall || extensionSessionPinned.has(connection)) {
      return;
   }
   // A locked instance has auto-install off already (duckdb_lockdown.ts).
   if (isConfigurationFrozen(connection)) {
      extensionSessionPinned.add(connection);
      return;
   }
   try {
      await connection.runSQL("SET autoinstall_known_extensions=false;");
      // DuckDB's default, set explicitly so a baked extension still loads.
      await connection.runSQL("SET autoload_known_extensions=true;");
      extensionSessionPinned.add(connection);
   } catch (error) {
      const detail = error instanceof Error ? error.message : String(error);
      if (policy === "local-only") {
         throw new Error(
            `Failed to disable DuckDB implicit extension auto-install under ` +
               `PUBLISHER_DUCKDB_EXTENSION_FETCH_POLICY=local-only; refusing to open a session that ` +
               `could still fetch from the network. Underlying error: ${detail}`,
            { cause: error },
         );
      }
      logger.warn(
         "Failed to pin DuckDB extension session settings",
         duckDBErrorLogFields(error),
      );
   }
}

export async function installAndLoadExtension(
   connection: DuckDBConnection,
   extensionName: string,
   fromCommunity = false,
): Promise<void> {
   const policy = getExtensionFetchPolicy();

   // `local-only` never fetches: it relies on the extension being baked into
   // the image, and a missing one fails the LOAD below loudly.
   if (policy === "on-demand") {
      try {
         // Plain INSTALL only fetches a missing extension. Not FORCE: it
         // re-fetches even a baked extension, drifting the binary past the
         // offline-verified build.
         const installCommand = fromCommunity
            ? `INSTALL ${extensionName} FROM community;`
            : `INSTALL ${extensionName};`;
         await connection.runSQL(installCommand);
         logger.info(`${extensionName} extension installed`);
      } catch (error) {
         logger.info(
            `${extensionName} extension already installed or install skipped`,
            duckDBErrorLogFields(error),
         );
      }
   }

   try {
      await connection.runSQL(`LOAD ${extensionName};`);
      logger.info(`${extensionName} extension loaded`);
      if (extensionName === "httpfs") {
         // httpfs seeds the S3 settings from the AWS_* environment; blank them
         // so no SQL on this session reads them back (duckdb_lockdown.ts).
         await clearAmbientS3Settings(connection, { httpfsLoaded: true });
      }
   } catch (error) {
      if (policy === "local-only") {
         const detail = error instanceof Error ? error.message : String(error);
         logger.warn("DuckDB extension unavailable under local-only policy", {
            extension: extensionName,
            policy,
            ...duckDBErrorLogFields(error),
         });
         throw new Error(
            `DuckDB extension '${extensionName}' is not available locally and ` +
               `PUBLISHER_DUCKDB_EXTENSION_FETCH_POLICY=local-only forbids fetching it. Bake the ` +
               `'${extensionName}' extension into the image (or a pre-populated ` +
               `~/.duckdb/extensions directory), or set ` +
               `PUBLISHER_DUCKDB_EXTENSION_FETCH_POLICY=on-demand to allow fetching missing ` +
               `extensions on first use. Underlying LOAD error: ${detail}`,
            { cause: error },
         );
      }
      throw error;
   }
}

export function sanitizeSecretName(name: string): string {
   return `secret_${name.replace(/[^a-zA-Z0-9_]/g, "_")}`;
}

export function escapeSQL(value: string): string {
   return value.replace(/'/g, "''");
}

/** Rows out of a DuckDBConnection.runSQL result, in either shape it returns. */
export function runSQLRows(result: unknown): Record<string, unknown>[] {
   if (Array.isArray(result)) return result as Record<string, unknown>[];
   const rows = (result as { rows?: unknown }).rows;
   return Array.isArray(rows) ? (rows as Record<string, unknown>[]) : [];
}
