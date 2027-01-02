// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One DuckDB instance per database file, per process.
 *
 * DuckDB does not support two instances of one database file in one process:
 * Windows refuses the second open ("being used by another process"), and on
 * Linux and macOS it is unsupported (a second instance can read stale data or
 * corrupt writes). `@malloydata/db-duckdb` already shares an instance between
 * connections whose configuration is identical, keyed by a share key that
 * digests every option, including `setupSQL`.
 *
 * A connection edit builds a new connection generation while the old one
 * drains (environment.ts, RETIRED_CONNECTION_DRAIN_MS), and a re-derived build
 * plan opens the edited connection at once. An edit to `setupSQL` or the
 * attached databases (the only DuckDB fields Publisher's API exposes) changes
 * the share key, so the new generation used to open a second instance of the
 * same file.
 *
 * This module closes that gap: when a connection is about to open a file an
 * open instance already holds, and the two differ only in settings DuckDB
 * applies per session (`setupSQL`, run by each connection in `setupOnce`), the
 * new connection is pointed at the open instance. When the instances would
 * differ in a setting DuckDB fixes when it opens the file (access mode,
 * threads, memory limit, extensions, security policy, directories), the new
 * connection is refused with {@link DuckDBInstanceSettingsChangedError}
 * instead of opening a second instance: those settings cannot change while the
 * file is open, so the change applies after a restart. Publisher's API cannot
 * change them; only an edit to publisher.config.json under a running server
 * can.
 *
 * Load-pool workers are worker threads that fetch schemas through the main
 * thread's connections (package_load_pool.ts), so they never open these files.
 *
 * Sharing never crosses an isolation scope ({@link DuckDBIsolationScope}): the
 * environment, package, destination root or session a connection was built
 * for, with its name and kind. db-duckdb's share key leaves the connection
 * name out and isolates owners only because each sets its own working
 * directory; the scope makes that isolation Publisher's own, so it holds if
 * either assumption changes.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { AsyncLocalStorage } from "async_hooks";
import * as fs from "fs";
import * as path from "path";
import {
   DUCKDB_1_5_SQL_OPTIONS,
   DUCKDB_DISABLED_OPTIMIZERS,
   DUCKDB_STORAGE_COMPATIBILITY_VERSION,
   getDuckDBBulkDeallocationFlushThreshold,
   getDuckDBMemoryLimit,
   getDuckDBThreads,
   withAsyncThreadsCap,
   withDisabledOptimizers,
} from "../../config";
import {
   ConnectionSetupCrashedError,
   DUCKDB_DRAIN_OVERDUE_MESSAGE,
   DUCKDB_DELETED_FILE_UNMOVED_MESSAGE,
   DuckDBInstanceReplacingError,
   DuckDBInstanceUnrecoverableError,
} from "../../errors";
import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import { fatalErrorType } from "../../duckdb_fatal";
import {
   bindDuckDBHandle,
   dbDuckDBBindingFieldsMatch,
   deadInstanceClosed,
   type DuckDBActiveInstance,
   hardCloseIfAwaitingHandle,
   hasActiveDBs,
   instanceOfHandle,
   isDeadDuckDBInstance,
   isInvalidatedDuckDBConnection,
   isKeptDownDuckDBInstance,
   isSetupKilledDuckDBInstance,
   onDuckDBInstanceDead,
   releaseDeadInstanceIfIdle,
   duckDBCallsInFlight,
   whenDuckDBCallsDrain,
   boundDuckDBInstanceOf,
} from "./duckdb_hard_close";
import {
   differsOnlyInLockedSetup,
   duckDBInstanceId,
   duckDBInstanceOf,
   duckDBSetupLockOf,
   isInstanceLocked,
   isLockedByOptions,
   isNativeInstanceLocked,
   lockNativeInstance,
   assertExternalAccessOff,
   markInstanceLocked,
   isNetworkedTempDirectory,
   openTimeLockdownOptions,
   preloadExcel,
   recordInstancePin,
   relativeReadsAtOpen,
   removeInstanceSecretDirectory,
   runAsInternalStatement,
   runAsOperatorSetup,
   type CheckedConnection,
   tokenizeDuckDBSQL,
} from "./duckdb_lockdown";
import { regexMatchRefusal } from "./duckdb_regex_match";
import { recordRenderedDuckDBInstanceMemoryLimit } from "./duckdb_instance_caps";
import { sqlString } from "../core/quoting";
import { assertTestSeam } from "../../test_seam";
import { sha256Hex } from "../address/digest";

let setupCapReadFailureLogged = false;

const SETUP_MEMORY_LIMIT_SQL =
   "SELECT current_setting('memory_limit') AS memory_limit";

/**
 * When a connection's setupSQL may have set the instance's `memory_limit`,
 * record the limit in effect after it (duckdb_instance_caps.ts), so the
 * memory sum counts the operator's cap rather than the one the instance
 * opened with. Run in the setup, before any lock refuses a read of it.
 * Best effort: a read that fails records nothing.
 */
async function recordSetupMemoryLimit(
   connection: DuckDBConnectionInternals,
): Promise<void> {
   if (!/memory_limit|max_memory/i.test(connection.normalized.setupSQL ?? "")) {
      return;
   }
   try {
      const result = await runAsInternalStatement(SETUP_MEMORY_LIMIT_SQL, () =>
         connection.runDuckDBQuery(SETUP_MEMORY_LIMIT_SQL),
      );
      const rows = (result as { rows?: { memory_limit?: unknown }[] }).rows;
      const limit = rows?.[0]?.memory_limit;
      if (typeof limit === "string") {
         recordRenderedDuckDBInstanceMemoryLimit(
            activeDBOf(connection)?.instance,
            limit,
         );
      }
   } catch (error) {
      // The sum keeps the instance's own default. Said once a process: every
      // setup that reads it fails the same way.
      if (!setupCapReadFailureLogged) {
         setupCapReadFailureLogged = true;
         logger.warn(
            "Could not read the memory_limit a connection's setupSQL set; the memory sum counts its instance at the default, and this is not logged again",
            { connection: connection.name, errorCode: errorCodeOf(error) },
         );
      }
   }
}

/** The statements of `sql`, those that are only a comment left out. */
function statementsOf(sql: string): string[] {
   const statements: string[] = [];
   let start = 0;
   let empty = true;
   for (const token of tokenizeDuckDBSQL(sql)) {
      if (token.kind === "punct" && token.value === ";") {
         if (!empty) statements.push(sql.slice(start, token.start));
         start = token.start + 1;
         empty = true;
      } else if (token.kind !== "comment") {
         empty = false;
      }
   }
   if (!empty) statements.push(sql.slice(start));
   return statements;
}

const DISABLED_OPTIMIZERS_SQL =
   "SELECT current_setting('disabled_optimizers') AS disabled";

/**
 * Run a connection's `setup`, keeping Publisher's disabled optimizers
 * (config.ts, DUCKDB_DISABLED_OPTIMIZERS) in the instance's list. The instance
 * opens with them, but a `SET` or `RESET` of `disabled_optimizers` in the
 * setupSQL replaces the whole list. Text that names an optimizer runs one
 * statement at a time (Malloy splits only at a `;` before a line break), and
 * they are added back after each: before the next one reads data or locks the
 * configuration. The list is checked once more at the end, where a lock that
 * keeps them out fails the setup.
 */
async function keepingOptimizersDisabled(
   connection: DuckDBConnectionInternals,
   setup: () => Promise<void>,
): Promise<void> {
   if ((connection.normalized.setupSQL ?? "").trim() === "") return setup();
   const run = connection.runDuckDBQuery;
   const restore = async (): Promise<void> => {
      const { rows } = (await runAsInternalStatement(
         DISABLED_OPTIMIZERS_SQL,
         () => run.call(connection, DISABLED_OPTIMIZERS_SQL),
      )) as { rows: { disabled: string }[] };
      const disabled = rows[0].disabled.split(",").map((name) => name.trim());
      if (DUCKDB_DISABLED_OPTIMIZERS.every((name) => disabled.includes(name))) {
         return;
      }
      const all = withDisabledOptimizers(disabled.join(","));
      await run.call(
         connection,
         `SET disabled_optimizers=${sqlString(all, "duckdb")}`,
      );
   };
   // Setup's own statements all go through this method, and every other
   // statement of the connection waits for the setup.
   connection.runDuckDBQuery = async (sql) => {
      if (!/optimizer/i.test(sql)) return run.call(connection, sql);
      let result: unknown;
      for (const statement of statementsOf(sql)) {
         result = await run.call(connection, statement);
         await restore();
      }
      return result;
   };
   try {
      await setup();
      await restore();
   } finally {
      delete (connection as Partial<DuckDBConnectionInternals>).runDuckDBQuery;
   }
}

/** What a MotherDuck connection does without each open option it refuses. */
const WITHOUT_OPTION: Readonly<Record<string, string>> = {
   disabled_optimizers: "a cast of a CSV column may read the file's text",
   error_on_division_by_zero: "a division by zero fails the query",
   lambda_syntax: "a lambda written x -> x + 1 fails the query",
   regex_match_operator_semantics:
      "SQL that uses ~ or !~ is refused, but in a view or macro stored in the database it matches any part of the text",
};

/** Logs each refused option once in the life of the server. */
class OptionRefusals {
   private readonly logged = new Set<string>();

   log(option: string, connection: string): void {
      if (this.logged.has(option)) return;
      this.logged.add(option);
      logger.warn(
         `MotherDuck refused ${option}, so its connections open without it: ${WITHOUT_OPTION[option]}. This is not logged again`,
         { connection },
      );
   }
}
const optionRefusals = new OptionRefusals();

/**
 * The options `connection`'s open failed over because MotherDuck refused them,
 * by an error that names them. DuckDB itself knows them, so any other instance
 * that refuses one fails, but MotherDuck's extension is not ours to test: it
 * answers without them rather than not at all. Any other failure (a bad
 * token) is not tried twice.
 */
function optionsRefusedBy(connection: DuckDBConnectionInternals): string[] {
   if (!isMotherDuckDatabasePath(connection.normalized.databasePath)) return [];
   const message = (connection.setupError?.message ?? "").toLowerCase();
   const refused = Object.keys(WITHOUT_OPTION).filter(
      (option) =>
         message.includes(option) && !connection.refusedOptions?.has(option),
   );
   for (const option of refused) optionRefusals.log(option, connection.name);
   return refused;
}

/**
 * Hold a MotherDuck connection to {@link regexMatchRefusal} unless its session
 * answers that `~` matches the whole text. The session is asked, so this
 * holds for one that joined an instance another connection opened, and for an
 * option that was dropped with no error. Before the setupSQL runs, whose own
 * `SET` of it wins.
 */
async function checkRegexMatches(
   connection: DuckDBConnectionInternals,
): Promise<void> {
   if (
      !connection.connection ||
      !isMotherDuckDatabasePath(connection.normalized.databasePath)
   ) {
      return;
   }
   const option = "regex_match_operator_semantics";
   let holds = false;
   try {
      const answer = await connection.connection.runAndReadAll(
         `SELECT current_setting('${option}')`,
      );
      holds = answer.getRows()[0]?.[0] === DUCKDB_1_5_SQL_OPTIONS[option];
   } catch {
      // Not known to hold, so refused.
   }
   connection.checkStatement = holds
      ? undefined
      : regexMatchRefusal(connection.name);
}

/** A connection's settings, as `@malloydata/db-duckdb` normalized them. */
interface NormalizedDuckDBConfig {
   databasePath: string;
   setupSQL?: string;
   effectiveShareable?: boolean;
   [option: string]: unknown;
}

/** What this module reads and wraps on a `DuckDBConnection`. */
interface DuckDBConnectionInternals extends CheckedConnection {
   name: string;
   normalized: NormalizedDuckDBConfig;
   connection: {
      run(sql: string): Promise<unknown>;
      runAndReadAll(sql: string): Promise<{ getRows(): unknown[][] }>;
   } | null;
   shareKey: string;
   setupError?: Error;
   /** Publisher's own mark: the open options MotherDuck refused, which this connection opens without. */
   refusedOptions?: Set<string>;
   connecting?: Promise<void>;
   /** Set by `close()`, for good. */
   closed: boolean;
   /** `@malloydata/db-duckdb`'s private memo of the setup its statements wait for. */
   isSetup?: Promise<void>;
   init(): Promise<void>;
   close(): Promise<void>;
   detachInstance(): void;
   buildInstanceOptions(opts?: unknown): Record<string, string>;
   setupOnce(): Promise<void>;
   applyFinalBaseline(): Promise<void>;
   runDuckDBQuery(sql: string): Promise<unknown>;
   // MALLOY-GAP(unfiled): a public DuckDBConnection read of whether its setup has run (and a way to have it run again), in place of this private field
   /** `@malloydata/db-duckdb`'s private flag: its setupSQL has run on this connection, so a shareable connection's idle re-attach skips it. */
   connectionSetupRan?: boolean;
}

/** The open instance holding one file, and the settings it was opened with. */
interface OpenFile {
   instanceKey: string;
   activeDB: DuckDBActiveInstance;
   /** The isolation scope of the connections on it ({@link scopeKeyOf}). */
   scope: string;
}

/**
 * What a DuckDB connection Publisher builds belongs to. Two connections share
 * an instance only when their scopes, and their connection names, are equal.
 */
export interface DuckDBIsolationScope {
   /** What owns the connection. */
   owner: "environment" | "destination" | "package" | "session";
   /**
    * The owner's root: the environment, destination or package directory as
    * configured (not resolved through symlinks, so two packages reached
    * through one directory stay two sandboxes), or a session's own directory.
    */
   root: string;
   /** The connection's kind: its configured type, or `sandbox`, `session`. */
   kind: string;
   /**
    * Whether the generation building the connection still serves. A retired
    * generation that is draining never changes the held-down list: its
    * refused lookups and its drain escalation list nothing, and its fresh
    * opens clear nothing. Only a death still lists, whoever's it is.
    */
   current?: () => boolean;
   /**
    * Which of the packages that held this root, one after another, builds the
    * connection (environment/package_sandbox_eras.ts). Two eras never share an
    * instance; the scope is one all the same, so what is listed of it is listed once.
    */
   era?: string;
}

/** The scope a construction inside {@link withDuckDBIsolationScope} takes. */
const constructionScope = new AsyncLocalStorage<DuckDBIsolationScope>();
/** Each connection's scope key, taken when it first opens. */
const connectionScopes = new WeakMap<object, string>();
/** Each connection's {@link DuckDBIsolationScope.current}, when its scope sets one. */
const connectionCurrent = new WeakMap<object, () => boolean>();
/** The scope key each instance was opened for. */
const instanceScopes = new WeakMap<DuckDBActiveInstance, string>();
/** The scope key of a connection built outside any scope. */
const UNSCOPED = "unscoped";
let privateInstances = 0;

/**
 * Run `construct` so every DuckDB connection it builds, synchronously or in
 * any async continuation of it, opens in `scope`. A connection opens in its
 * constructor, so the scope must surround the construction itself.
 */
export function withDuckDBIsolationScope<T>(
   scope: DuckDBIsolationScope,
   construct: () => T,
): T {
   return constructionScope.run(scope, construct);
}

const openFiles = new Map<string, OpenFile>();
/** Each file instance's own entry, kept past a last close mid-call that drops it from `openFiles`, so its death still holds the file. */
const fileOf = new WeakMap<DuckDBActiveInstance, [string, OpenFile]>();
/** The instance each connection's last open registered or joined, as read when its init settled. */
const registeredOn = new WeakMap<object, DuckDBActiveInstance>();
/** The connections whose db-duckdb init is running right now (it builds its instance options synchronously). */
const opening = new WeakSet<object>();
/**
 * The secret directory a connection's own open created
 * ({@link openTimeLockdownOptions}), held until its init settles.
 */
const openedSecretDirectory = new WeakMap<object, string>();
/**
 * The secret directory each instance opened with, by its shared instance (or,
 * in shareable mode, by the connection that owns its instance): removed when
 * that instance closes, so a secret written there goes with it (a process
 * exit leaves it, and nothing reads it again).
 */
const secretDirectoryOf = new WeakMap<object, string>();
/** Instances holding a file whose connection was deleted (retireDuckDBFile): never joined again; a later open of the path waits for each to close. Keyed by the instance, which outlives a join that replaces its file entry. */
const retiredInstances = new WeakSet<DuckDBActiveInstance>();
/** A deleted connection's file not yet moved aside (it was open where an open file cannot be renamed, as on Windows): any open of the path moves it first, or is refused. */
const pendingMoves = new Map<string, () => Promise<void>>();
/** How many opens each pending move has failed for (see DELETED_FILE_MOVE_ATTEMPTS). */
const failedMoves = new WeakMap<() => Promise<void>, number>();
/**
 * The opens a deleted connection's file may fail to move for with the
 * retryable refusal. A move that fails this often is not a file still
 * closing (the reopen waits for the retired instance first) but one that
 * cannot be moved, so the opens after it are refused for what it is: the
 * file must be removed, or the server restarted, which moves it at startup.
 * Every open still tries the move, so one that comes free is taken.
 */
const DELETED_FILE_MOVE_ATTEMPTS = 3;
/** Wrappers refused because a deleted file could not be moved: replaced on the next lookup, so it tries the move again. */
const refusedUnmoved = new WeakSet<object>();
/** Dead instances by file, with the scope that held them: a file reopens only after its dead instance closes, never a second open of it. */
const deadFiles = new Map<string, OpenFile>();
/** The share key each no-file instance was opened under: its connection's identity once the instance is gone. */
const instanceShareKeys = new WeakMap<DuckDBActiveInstance, string>();
/** No-file share keys whose instance was abandoned past the cap, each with the scope it holds down: refused at open, as an abandoned file is, until the process restarts. */
const downShareKeys = new Map<string, string>();
/** The connections no lookup reopens for now, by scope key, each with why and (for a drain) the instance that holds it: the record `/status` lists from (the live scopes among them) and strict liveness reads through that list. A fresh open of the scope clears it; a restart clears a refused key. */
const heldDownScopes = new Map<
   string,
   { source: HeldDownSource; dead?: DuckDBActiveInstance }
>();
/** Connections whose own setup crashed their database engine, by their config's key ({@link setupCrashKey}): a fault of that configuration, so an edit of it, which changes the key, clears it. Process memory, so a restart clears it too, and usually reruns the crash; not listed as held down. */
const setupCrashes = new Map<
   string,
   { fatalType: "INTERNAL" | "FATAL"; connection: string }
>();
/** Dead instances whose lost connection is already logged. */
const lostLogged = new WeakSet<DuckDBActiveInstance>();
/** Dead instances a lookup has already waited a full window for without a drain. */
const overdue = new WeakSet<DuckDBActiveInstance>();
/** The overdue dead instance each wrapper was refused for good on, so its close can free the wrapper again. */
const overdueRefusals = new WeakMap<object, DuckDBActiveInstance>();
/** Overdue dead instances that have since closed: the refusals above no longer hold. */
const closedAfterOverdue = new WeakSet<DuckDBActiveInstance>();
/**
 * A first open of a file in flight. A second connection to the same file waits
 * for it rather than opening the file again: both would otherwise find no open
 * instance and each create one. A no-file instance (in-memory, MotherDuck)
 * shares an entry here too, under a key carrying a NUL so no file path can
 * collide with it.
 */
const pendingOpens = new Map<string, Promise<void>>();
/**
 * The databases Publisher ATTACHed on each instance, by the connection that
 * attached them ({@link attachmentOwner}). ATTACHed catalogs (and the secrets they use) belong to
 * the instance, not to a session, so a later generation of the same connection
 * on the same instance must replace what an earlier one attached (see
 * {@link recordedAttachments}).
 */
const attachmentsOn = new WeakMap<
   DuckDBActiveInstance,
   Map<string, AttachmentRecord>
>();
/** The attach run in progress per instance and connection. */
const attachRuns = new WeakMap<
   DuckDBActiveInstance,
   Map<string, Promise<unknown>>
>();
/**
 * Per connection ({@link attachmentOwner}), how many open instances hold a
 * record of attachments it made. An instance's entries are dropped when it
 * closes ({@link dropAliases}), so this stays bounded by what is open.
 */
const ownersWithAttachments = new Map<string, number>();

/** Count `owner` up (`by` 1) or down (`by` -1) in {@link ownersWithAttachments}. */
function countAttachmentOwner(owner: string, by: 1 | -1): void {
   const count = (ownersWithAttachments.get(owner) ?? 0) + by;
   if (count > 0) ownersWithAttachments.set(owner, count);
   else ownersWithAttachments.delete(owner);
}
let installed = false;

/** How long a close waits for its connection's open before closing anyway. */
const CLOSE_WAIT_MS = 10_000;
let closeWaitMs = CLOSE_WAIT_MS;
/**
 * How long an open waits for a locked instance of the same file to close when
 * the two differ only in their setup (duckdb_lockdown.ts): a connection edit's
 * new generation waits for the old one, which drains within
 * RETIRED_CONNECTION_DRAIN_MS (environment.ts, 30 s), with margin.
 */
const LOCKED_REOPEN_WAIT_MS = 45_000;
let lockedReopenWaitMs = LOCKED_REOPEN_WAIT_MS;

/**
 * Raised instead of opening a DuckDB database file an instance opened for
 * another environment, package or connection holds: the two would share its
 * tables, attached catalogs and secrets.
 */
export class DuckDBFileScopeConflictError extends Error {
   constructor(file: string) {
      super(
         `DuckDB database file "${file}" is already open for another ` +
            `environment, package or connection. Two connections never ` +
            `share a database file; give each its own directory and name.`,
      );
      this.name = "DuckDBFileScopeConflictError";
   }
}

/**
 * Raised instead of opening a second instance of a file an open instance holds
 * with different open-time settings.
 */
export class DuckDBInstanceSettingsChangedError extends Error {
   constructor(file: string) {
      super(
         `DuckDB database file "${file}" is already open with different ` +
            `open-time settings (access mode, threads, memory limit, ` +
            `extensions, security policy or directories). DuckDB fixes those ` +
            `when it opens a file, and two instances of one file are not ` +
            `supported, so the change applies after a restart.`,
      );
      this.name = "DuckDBInstanceSettingsChangedError";
   }
}

/** Whether `connection` was refused while its file's dead instance drained: sticky until the wrapper is closed. */
function refusedWhileDraining(connection: DuckDBConnection): boolean {
   return (
      (connection as unknown as DuckDBConnectionInternals).setupError instanceof
      DuckDBInstanceReplacingError
   );
}

/** The refusal of a connection held down for good, once its open settles; a lookup throws it as-is, since the attach path would wrap or swallow it. */
export async function heldDownRefusal(
   connection: DuckDBConnection,
): Promise<DuckDBInstanceUnrecoverableError | undefined> {
   const internals = connection as unknown as DuckDBConnectionInternals;
   await internals.connecting?.catch(() => undefined);
   return internals.setupError instanceof DuckDBInstanceUnrecoverableError
      ? internals.setupError
      : undefined;
}

/** Whether a cached wrapper must be replaced: its instance died, it was refused as draining or for a deleted file it could not move aside (the next lookup tries again), or it was held down for a drain that has since ended. An abandoned file's wrapper stays, refused. */
export function mustEvictDuckDBConnection(
   connection: DuckDBConnection,
): boolean {
   const overdueOn = overdueRefusals.get(connection);
   return (
      isInvalidatedDuckDBConnection(connection) ||
      refusedWhileDraining(connection) ||
      refusedUnmoved.has(connection) ||
      (overdueOn !== undefined && closedAfterOverdue.has(overdueOn))
   );
}

/** Whether `databasePath` names a MotherDuck catalog, which DuckDB attaches at open with no ATTACH statement to show it. */
export function isMotherDuckDatabasePath(
   databasePath: string | undefined,
): boolean {
   return (
      databasePath !== undefined &&
      (databasePath.startsWith("md:") || databasePath.startsWith("motherduck:"))
   );
}

/**
 * The file a DuckDB connection opens, in one canonical spelling per file, or
 * undefined when it opens no file (in-memory, MotherDuck). Symlinks are
 * resolved where the file or its directory exists, and the path is case-folded
 * on Windows, whose file system is case-insensitive.
 */
export function canonicalDuckDBFile(
   databasePath: string | undefined,
   platform: NodeJS.Platform = process.platform,
): string | undefined {
   if (
      !databasePath ||
      databasePath === ":memory:" ||
      isMotherDuckDatabasePath(databasePath)
   ) {
      return undefined;
   }
   let resolved = path.resolve(databasePath);
   try {
      resolved = fs.realpathSync.native(resolved);
   } catch {
      // A file not created yet: resolve its directory instead.
      try {
         resolved = path.join(
            fs.realpathSync.native(path.dirname(resolved)),
            path.basename(resolved),
         );
      } catch {
         // Neither exists yet; the resolved path is the best spelling.
      }
   }
   return platform === "win32" ? resolved.toLowerCase() : resolved;
}

/**
 * The settings DuckDB fixes when it opens a file: every normalized option
 * except the ones each connection applies to its own session.
 */
export function instanceKeyOf(normalized: NormalizedDuckDBConfig): string {
   const { setupSQL: _setupSQL, ...instanceSettings } = normalized;
   return JSON.stringify(
      Object.keys(instanceSettings)
         .sort()
         .map((key) => [key, instanceSettings[key]]),
   );
}

/** Whether `open` still names a live instance in Malloy's bookkeeping. */
function isLive(open: OpenFile): boolean {
   if (open.activeDB.connections.length === 0) return false;
   return Object.values(DuckDBConnection.activeDBs).includes(open.activeDB);
}

/**
 * Point every later connection to a file an open instance already holds at
 * that instance, and cap each new instance's thread pool. Idempotent;
 * installed once per process (connection.ts).
 */
export function installDuckDBInstanceSharing(): void {
   if (installed) return;
   installed = true;
   const proto =
      DuckDBConnection.prototype as unknown as DuckDBConnectionInternals;
   const init = proto.init;
   const close = proto.close;
   const detachInstance = proto.detachInstance;
   const buildInstanceOptions = proto.buildInstanceOptions;
   const setupOnce = proto.setupOnce;
   const applyFinalBaseline = proto.applyFinalBaseline;
   // This patches `@malloydata/db-duckdb` internals. If a release reshapes
   // them, sharing and the thread cap are skipped (the second-instance
   // limitation and one-per-core pools return) rather than guessed at;
   // duckdb_instance_sharing.spec.ts fails on the upgrade.
   if (!dbDuckDBInternalsMatch()) {
      logger.warn(
         "DuckDB instance sharing and the thread cap are off: @malloydata/db-duckdb's internals changed shape",
      );
      return;
   }

   // A dead instance leaves the share key and open-files map at once; its file waits for it to close.
   onDuckDBInstanceDead((dead) => {
      const held = fileOf.get(dead);
      if (held) {
         const [file, last] = held;
         const current = openFiles.get(file);
         const open = current?.activeDB === dead ? current : last;
         // A fresh instance that opened the file after a last close mid-call keeps it, so the file is not refused; if this one is then abandoned the file is open twice natively, and it is listed below because only a restart frees it.
         if (!current || current === open) deadFiles.set(file, open);
         // A setup crash is its connection's configuration fault, answered by its latch; a lookup that meets the refused file after an edit lists it then.
         const setupKill = isSetupKilledDuckDBInstance(dead);
         void deadInstanceClosed(dead).then((outcome) => {
            // The file stays refused for good, so it is listed now rather than when a lookup next hits it.
            if (outcome === "abandoned") {
               if (!setupKill) holdDown(dead, open.scope, "file_instance");
            } else {
               if (deadFiles.get(file) === open) deadFiles.delete(file);
               // A hold-down for a drain that outlasted both windows ends with the drain: the file is free, unless another instance's hold now stands on its scope.
               if (overdue.has(dead)) {
                  closedAfterOverdue.add(dead);
                  if (heldDownScopes.get(open.scope)?.dead === dead) {
                     heldDownScopes.delete(open.scope);
                  }
               }
            }
         });
      } else if (isKeptDownDuckDBInstance(dead)) {
         // Synchronous, before any lookup can open a replacement under the same key.
         const key = instanceShareKeys.get(dead);
         if (key !== undefined) {
            const scope = instanceScopes.get(dead) ?? UNSCOPED;
            downShareKeys.set(key, scope);
            if (!isSetupKilledDuckDBInstance(dead)) {
               holdDown(dead, scope, "abandoned_cap");
            }
         }
      }
      dropAliases(dead);
   });

   // DuckDB starts one thread per core per instance, and a process holds many
   // instances: cap each pool unless the connection sets its own `threads`
   // (config.ts, getDuckDBThreads). The shareable-mode `:memory:` primary
   // passes through here too.
   // Every instance opens without the optimizers config.ts names, and runs SQL
   // as DuckDB 1.5 did where config.ts says so.
   // Every instance also opens under the open-time lockdown
   // (duckdb_lockdown.ts): the host's persistent secrets never read, and an
   // unrestricted instance's own secret directory, which no other reads.
   proto.buildInstanceOptions = function (
      this: DuckDBConnectionInternals,
      opts?: unknown,
   ): Record<string, string> {
      const restricted =
         this.normalized.lockConfiguration === true ||
         (this.normalized.securityPolicy ?? "none") !== "none";
      // Only an open gets a secret directory of its own. Any other call reads
      // the options without opening anything, and gets them with persistent
      // secrets off, so an open that ever bypassed init stays closed to them.
      const lockdown = openTimeLockdownOptions(
         restricted || !opening.has(this),
         isNetworkedTempDirectory(this.normalized.tempDirectory),
      );
      if (lockdown.secret_directory !== undefined) {
         openedSecretDirectory.set(this, lockdown.secret_directory);
      }
      const options: Record<string, string> = {
         ...withStorageCompatibility(
            withInstanceMemoryBounds(
               withThreadCap(buildInstanceOptions.call(this, opts)),
            ),
         ),
         ...lockdown,
         disabled_optimizers: withDisabledOptimizers(),
         ...DUCKDB_1_5_SQL_OPTIONS,
      };
      for (const option of this.refusedOptions ?? []) delete options[option];
      return options;
   };

   // An instance Malloy locks (the sandboxed and local tiers) turns external
   // access off before any Publisher code runs on it, after which no extension
   // can load; `excel` is not built in (nor are `json` and `icu` everywhere),
   // so they are loaded here, on the fresh connection, or `.xlsx` reads, and
   // Malloy's own baseline, would break.
   const initThenPreload = function (
      this: DuckDBConnectionInternals,
   ): Promise<void> {
      const openInstance = (): Promise<void> => {
         opening.add(this);
         try {
            return init.call(this);
         } finally {
            opening.delete(this);
         }
      };
      const openWithoutRefused = async (): Promise<void> => {
         await openInstance();
         const refused = optionsRefusedBy(this);
         if (refused.length === 0) return;
         keepSecretDirectory(this, undefined);
         this.refusedOptions = new Set([
            ...(this.refusedOptions ?? []),
            ...refused,
         ]);
         this.setupError = undefined;
         return openWithoutRefused();
      };
      return openWithoutRefused().then(async () => {
         await checkRegexMatches(this);
         // Read before the awaits below: a joiner can kill the instance meanwhile, dropping its share key.
         const registered = DuckDBConnection.activeDBs[this.shareKey];
         if (registered) registeredOn.set(this, registered);
         else registeredOn.delete(this);
         keepSecretDirectory(this, registered);
         const restricted =
            this.normalized.lockConfiguration === true ||
            (this.normalized.securityPolicy ?? "none") !== "none";
         const raw = this.connection;
         if (restricted && raw && !this.setupError && !isInstanceLocked(this)) {
            // Per-session settings a later joiner of the locked instance can
            // no longer set; it inherits these instance defaults instead.
            await raw.run("SET GLOBAL TimeZone='UTC'").catch(() => {});
            const workingDirectory = this.normalized.workingDirectory;
            if (typeof workingDirectory === "string") {
               await raw
                  .run(
                     `SET GLOBAL file_search_path=${sqlString(workingDirectory, "duckdb")}`,
                  )
                  .catch(() => {});
            }
            const files =
               typeof workingDirectory === "string" &&
               Array.isArray(this.normalized.allowedDirectories)
                  ? relativeReadsAtOpen(this, workingDirectory).files
                  : [];
            if (files.length > 0) {
               // Refused on an instance a sharer already restricted, which
               // already holds the same list.
               await raw
                  .run(
                     `SET allowed_paths=[${files
                        .map((file) => sqlString(file, "duckdb"))
                        .join(",")}]`,
                  )
                  .catch(() => {});
            }
            // Malloy's baseline extensions too: a build that does not link
            // them in (Windows) loads them from disk, which external access,
            // off before Malloy's baseline loads them, would refuse.
            // And `ducklake`, for a catalog kept in a local file under the
            // root (an env connection's setupSQL may attach one). Not on an
            // in-memory instance with no setupSQL (the package sandbox): no
            // setup of its own can attach a catalog, and no connection with
            // one shares it (setupSQL is in the share key). Loading it from
            // disk checks its signature on a burst of short-lived hashing
            // threads, about one per core, on every sandbox a package opens.
            const attachesCatalog =
               this.normalized.databasePath !== ":memory:" ||
               (this.normalized.setupSQL ?? "").trim() !== "";
            for (const extension of [
               "json",
               "icu",
               ...(attachesCatalog ? ["ducklake"] : []),
            ]) {
               await raw.run(`LOAD ${extension}`).catch(() => {});
            }
            await preloadExcel((sql) => raw.run(sql));
         }
      });
   };

   // A connection joining an instance that is already locked (same share key,
   // so the same baseline and post-open setup) skips Malloy's baseline: every
   // SET in it would be refused, and the instance holds its effects, the
   // per-session TimeZone and file_search_path included (set globally before
   // the lock). Its own setupSQL still runs, as on any shared instance: each
   // connection runs its own (see the header), confined like the first.
   const setUp = async function (
      this: DuckDBConnectionInternals,
      /** The instance this connection's own handle is on, when Malloy locks it: the lock state and the mark follow it, not the share key. */
      pinned?: object,
   ): Promise<void> {
      if (pinned ? isNativeInstanceLocked(pinned) : isInstanceLocked(this)) {
         // Malloy's own split (duckdb_connection.ts, splitSetupSQL).
         const setupSQL = this.normalized.setupSQL ?? "";
         await runAsOperatorSetup(async () => {
            await keepingOptimizersDisabled(this, async () => {
               for (const statement of setupSQL
                  .split(";\n")
                  .map((part) => part.trim())
                  .filter((part) => part !== "")) {
                  await this.runDuckDBQuery(statement);
               }
            });
            await recordSetupMemoryLimit(this);
         });
         this.connectionSetupRan = true;
         return;
      }
      // Malloy's baseline and the operator's setupSQL, before any caller
      // statement: not held to the one-statement rule (duckdb_lockdown.ts).
      // Malloy's own rule: a shareable connection's idle re-attach runs no setupSQL.
      // MALLOY-GAP(unfiled): a public DuckDBConnection read of whether its setup has run, in place of the private connectionSetupRan
      const reattachOnly =
         this.normalized.effectiveShareable === true &&
         this.connectionSetupRan === true;
      await runAsOperatorSetup(async () => {
         await keepingOptimizersDisabled(this, () => setupOnce.call(this));
         // A joiner must know the native instance is locked.
         if (!reattachOnly && this.normalized.lockConfiguration === true) {
            if (pinned) lockNativeInstance(pinned);
            else markInstanceLocked(this);
         }
         if (!reattachOnly) await recordSetupMemoryLimit(this);
      });
   };

   // On an instance Malloy locks, the check and the setup are one step: two
   // connections that open one sandbox at once would both find it unlocked,
   // and the lock the first takes refuses the second's next SET. One at a
   // time, the second finds it locked and joins it as any later one does.
   // A lock of its own, not `duckdbInstance`: a holder of that one may run a
   // statement that waits for this very setup, started by another caller.
   // A setup that fails lets the next one run, which locks the instance or
   // fails too, so no connection is ever used on one left unlocked.
   proto.setupOnce = async function (
      this: DuckDBConnectionInternals,
   ): Promise<void> {
      // The native instance this connection's own handle opened, not its
      // share key: two cold opens of one key each register an instance, and
      // the share key then names whichever registered last (proto.init
      // serializes them so this is normally the only one, but the lock
      // follows the handle regardless). boundDuckDBInstanceOf gives the shared
      // entry this wrapper bound to; its `.instance` is the native object the
      // lock functions key on, the same one duckDBInstanceOf reads by share key.
      const instance = isLockedByOptions(this)
         ? (boundDuckDBInstanceOf(this)?.instance ?? duckDBInstanceOf(this))
         : undefined;
      if (instance === undefined) return setUp.call(this);
      try {
         const locked = await duckDBSetupLockOf(instance).run(async () => {
            if (isNativeInstanceLocked(instance)) return false;
            await setUp.call(this, instance);
            return true;
         });
         // Joining takes no turn: its setupSQL holds up no other opener.
         if (!locked) await setUp.call(this, instance);
      } catch (error) {
         // Malloy keeps a failed setup for good; the connection's next
         // statement tries it again instead. Not with a setupSQL, which may
         // not be safe to run twice.
         // MALLOY-GAP(unfiled): a public DuckDBConnection way to have a failed setup run again, in place of clearing the private isSetup
         if ((this.normalized.setupSQL ?? "").trim() === "") {
            this.isSetup = undefined;
         }
         throw error;
      }
      // Confirm the setup on the connection's own handle, and refuse the
      // connection when it is incomplete. Only options that ask for
      // confinement (a security policy, or external access explicitly off)
      // have it to confirm; a connection Publisher locks itself is set up in
      // duckdb_lockdown.ts, which fails when one of its steps does.
      if (
         this.normalized.enableExternalAccess === false ||
         (this.normalized.securityPolicy ?? "none") !== "none"
      ) {
         await assertExternalAccessOff(this);
      }
   };

   // A confined connection's allowlist also takes its root's cwd-anchored
   // entries, so its relative reads pass (duckdb_lockdown.ts,
   // relativeReadsAtOpen). Malloy sets the allowlist from the normalized
   // options, which key the instance, so the entries ride along for this
   // baseline only and the options are left as they were.
   proto.applyFinalBaseline = async function (
      this: DuckDBConnectionInternals,
   ): Promise<void> {
      const { allowedDirectories, workingDirectory } = this.normalized;
      if (
         !Array.isArray(allowedDirectories) ||
         typeof workingDirectory !== "string"
      ) {
         return applyFinalBaseline.call(this);
      }
      const extra = relativeReadsAtOpen(this, workingDirectory).directories;
      if (extra.length === 0) return applyFinalBaseline.call(this);
      const normalized = this.normalized;
      this.normalized = {
         ...normalized,
         allowedDirectories: [...allowedDirectories, ...extra],
      };
      try {
         await applyFinalBaseline.call(this);
      } finally {
         this.normalized = normalized;
      }
   };

   // db-duckdb's `setup()` asks whether the connection is closed, then waits for
   // it to be open, and opens it again where it finds no handle. A close that ends
   // in between leaves none, and what would open here nobody would close.
   proto.init = function (this: DuckDBConnectionInternals): Promise<void> {
      if (this.closed) return Promise.reject(closedRefusal(this));
      const scope = scopeKeyOf(this);
      const normalized = this.normalized;
      const init = function (this: DuckDBConnectionInternals): Promise<void> {
         return initThenPreload.call(this).then(() => recordScope(this, scope));
      };
      // Shareable mode opens a private in-memory primary and ATTACHes the file
      // lazily, releasing it on idle; it holds no instance of the file.
      if (normalized.effectiveShareable) return init.call(this);
      const file = canonicalDuckDBFile(normalized.databasePath);
      if (!file) {
         // No file (in-memory, MotherDuck): db-duckdb still shares one
         // instance between connections with the same share key, so a joining
         // connection needs the same pin as a file's.
         const heldBy = downShareKeys.get(this.shareKey);
         if (heldBy !== undefined) {
            // Set synchronously, so the lookup that built this wrapper already sees it.
            this.setupError = new DuckDBInstanceUnrecoverableError();
            listIfCurrent(this, heldBy, "abandoned_cap");
            return Promise.resolve();
         }
         // A no-file instance shares one entry per share key, the same way a
         // file shares one per path. Serialize its opens through pendingOpens
         // too, under a key no file path can have (a file path never holds a
         // NUL), so a later open of this share key joins the first instance
         // rather than opening a second one beside it.
         const noFileKey = "\x00" + this.shareKey;
         const pendingNoFile = pendingOpens.get(noFileKey);
         if (pendingNoFile) {
            // Another connection with this share key is opening its instance
            // now: wait for it, then join that instance (the branch below
            // finds it cached), as a later open always does.
            return pendingNoFile.then(
               () => proto.init.call(this),
               () => proto.init.call(this),
            );
         }
         let cached: DuckDBActiveInstance | undefined =
            DuckDBConnection.activeDBs[this.shareKey];
         if (cached && !scopeMatches(cached, scope)) {
            openPrivately(this);
            cached = undefined;
         }
         const openedNoFile = (
            cached
               ? pinnedWhile(cached, () => init.call(this), this)
               : init.call(this)
         ).then(() => {
            const activeDB = cached ?? registeredOn.get(this);
            bindHandle(this, activeDB);
            if (
               activeDB &&
               !this.setupError &&
               !instanceShareKeys.has(activeDB)
            ) {
               instanceShareKeys.set(activeDB, this.shareKey);
            }
         });
         if (!cached) {
            // A first open: hold later opens of this share key until it
            // settles, so the next one joins this instance.
            const settled = openedNoFile.finally(() => {
               if (pendingOpens.get(noFileKey) === settled) {
                  pendingOpens.delete(noFileKey);
               }
            });
            pendingOpens.set(noFileKey, settled);
            return settled;
         }
         return openedNoFile;
      }

      const pending = pendingOpens.get(file);
      if (pending) {
         // Another connection is opening this file right now: wait for it,
         // then join its instance (or be refused) as any later open would.
         return pending.then(
            () => proto.init.call(this),
            () => proto.init.call(this),
         );
      }

      const draining = deadFiles.get(file);
      if (draining && draining.scope !== scope) {
         // Held for its own scope until it closes, as an open instance is: refused, never waited on or escalated by another scope.
         this.setupError = new DuckDBFileScopeConflictError(file);
         return Promise.resolve();
      }
      if (draining) {
         const dead = draining.activeDB;
         // Read before waiting, so lookups sharing one window cannot escalate each other.
         const wasOverdue = overdue.has(dead);
         return closeOutcomeWithin(dead, lockedReopenWaitMs).then((outcome) => {
            if (outcome === "closed") {
               if (deadFiles.get(file) === draining) deadFiles.delete(file);
               return proto.init.call(this);
            }
            if (outcome === "abandoned") {
               this.setupError = new DuckDBInstanceUnrecoverableError();
               listIfCurrent(this, draining.scope, "file_instance");
            } else if (wasOverdue) {
               // A call that ignores the interrupt holds it: listed for the strict probe, and ended by the drain's close, which frees this wrapper.
               if (isCurrentConnection(this)) {
                  holdDown(dead, draining.scope, "drain_overdue");
                  overdueRefusals.set(this, dead);
               }
               this.setupError = new DuckDBInstanceUnrecoverableError(
                  DUCKDB_DRAIN_OVERDUE_MESSAGE,
               );
            } else {
               overdue.add(dead);
               this.setupError = new DuckDBInstanceReplacingError();
            }
         });
      }

      const instanceKey = instanceKeyOf(normalized);
      let open = openFiles.get(file);
      if (open && !isLive(open)) {
         // Closed since (or by closeAllInstances): forget it, so a stale entry
         // never pins a closed instance or refuses a fresh open.
         openFiles.delete(file);
         open = undefined;
      }
      if (open && open.scope !== scope) {
         // Never aliased across scopes, and never a second instance of one
         // file: another environment, package or connection reaches this
         // file (through a symlink, or a path differing only in case).
         // Refused before any wait on a retired instance, as it is refused
         // when no connection of it was deleted.
         this.setupError = new DuckDBFileScopeConflictError(file);
         return Promise.resolve();
      }
      if (open && retiredInstances.has(open.activeDB)) {
         // Its connection was deleted: never joined, and never a second
         // instance of the path while it is open. Wait for the deleted
         // generation to drain, then open the path afresh.
         const held = open;
         return releasedWithin(held, lockedReopenWaitMs).then((released) => {
            if (!released) {
               this.setupError = new DuckDBInstanceReplacingError();
               return;
            }
            return proto.init.call(this);
         });
      }
      const moveAside = open ? undefined : pendingMoves.get(file);
      if (moveAside) {
         // The deleted database is moved before the path opens, never opened.
         return moveAside().then(
            () => {
               if (pendingMoves.get(file) === moveAside) {
                  pendingMoves.delete(file);
               }
               return proto.init.call(this);
            },
            (error: unknown) => {
               const failures = (failedMoves.get(moveAside) ?? 0) + 1;
               failedMoves.set(moveAside, failures);
               if (failures < DELETED_FILE_MOVE_ATTEMPTS) {
                  this.setupError = new DuckDBInstanceReplacingError();
                  return;
               }
               logger.error(
                  "A deleted connection's DuckDB file cannot be moved aside, so its path is not opened",
                  { file, failures, errorCode: errorCodeOf(error) },
               );
               refusedUnmoved.add(this);
               this.setupError = new DuckDBInstanceUnrecoverableError(
                  DUCKDB_DELETED_FILE_UNMOVED_MESSAGE,
               );
            },
         );
      }
      if (open && open.instanceKey !== instanceKey) {
         if (differsOnlyInLockedSetup(open.instanceKey, instanceKey)) {
            // A locked instance cannot take a different setup (its catalog
            // ATTACH, its secrets), and two instances of one file are not
            // supported: wait for the generation holding it to drain, then
            // open the file afresh with this connection's setup.
            const held = open;
            return releasedWithin(held, lockedReopenWaitMs).then((released) => {
               if (!released) {
                  this.setupError = new DuckDBInstanceSettingsChangedError(
                     file,
                  );
                  return;
               }
               return proto.init.call(this);
            });
         }
         this.setupError = new DuckDBInstanceSettingsChangedError(file);
         return Promise.resolve();
      }
      if (open) {
         const cached = DuckDBConnection.activeDBs[this.shareKey];
         if (cached && !scopeMatches(cached, scope)) openPrivately(this);
         // Malloy's init reads activeDBs synchronously, before its first
         // await, so this alias is seen and the open instance is reused.
         DuckDBConnection.activeDBs[this.shareKey] ??= open.activeDB;
      }
      const opened = (
         open
            ? pinnedWhile(open.activeDB, () => init.call(this), this)
            : init.call(this).then(() => true)
      ).then((live) => {
         if (!live) return;
         const activeDB = open?.activeDB ?? registeredOn.get(this);
         bindHandle(this, activeDB);
         if (activeDB && !this.setupError) {
            const entry = { instanceKey, activeDB, scope };
            openFiles.set(file, entry);
            fileOf.set(activeDB, [file, entry]);
         }
      });
      if (!open) {
         // A first open: hold later opens of this file until it settles.
         const settled = opened.finally(() => {
            if (pendingOpens.get(file) === settled) pendingOpens.delete(file);
         });
         pendingOpens.set(file, settled);
         return settled;
      }
      return opened;
   };

   // db-duckdb starts `init()` in the constructor and its `close()` does not
   // wait for it, so a connection closed before its first query would detach
   // nothing, and the instance its `init()` then registers would stay open
   // with a connection nobody detaches: a leaked instance, and a file lock
   // held until the process exits. The wait is bounded: a connect that hangs
   // (a remote database that never answers) must not hold an environment
   // delete or a shutdown with it. Past the bound the connection closes now,
   // and closes again once its connect settles, to detach what it registered.
   proto.close = async function (
      this: DuckDBConnectionInternals,
   ): Promise<void> {
      const connecting = this.connecting;
      if (connecting && !(await settlesWithin(connecting, closeWaitMs))) {
         logger.warn(
            "Closing a DuckDB connection whose open has not settled; its instance is released when it does",
            { waitedMs: closeWaitMs },
         );
         // A hard close requested meanwhile found no handle to free; the
         // deferred close detaches it, so retry then (duckdb_hard_close.ts).
         const closeLater = () =>
            close
               .call(this)
               .then(() =>
                  hardCloseIfAwaitingHandle(
                     this as unknown as DuckDBConnection,
                  ),
               );
         void connecting.then(closeLater, closeLater);
      }
      return close.call(this).then(() => {
         // Shareable mode: the instance this connection owned is closed.
         const dir = secretDirectoryOf.get(this);
         if (dir === undefined) return;
         secretDirectoryOf.delete(this);
         removeInstanceSecretDirectory(dir);
      });
   };

   proto.detachInstance = function (this: DuckDBConnectionInternals): void {
      const handle = this.connection;
      // A repeat close has nothing to detach; db-duckdb's detach would run against whatever the share key holds now.
      if (!handle) return;
      const bound = instanceOfHandle(handle);
      if (bound && isDeadDuckDBInstance(bound)) {
         // db-duckdb's detach reads the share key, which may hold a fresh instance; the death module closes this one.
         bound.connections = bound.connections.filter((c) => c !== handle);
         return;
      }
      const activeDB = DuckDBConnection.activeDBs[this.shareKey];
      // db-duckdb closes the instance with its last detach, whichever wrapper that is, under a call still running on this one; each wrapper with a call in flight holds the instance until its call settles, so a failing call can still ask the instance whether it died.
      const unpin =
         activeDB?.connections.includes(handle as never) &&
         duckDBCallsInFlight(this) > 0
            ? pinInstance(activeDB, this)
            : undefined;
      detachInstance.call(this);
      if (unpin) {
         whenDuckDBCallsDrain(this, unpin);
         return;
      }
      if (!activeDB || activeDB.connections.length > 0) return;
      dropAliases(activeDB);
   };
}

let bindingWarned = false;

/**
 * Retire a deleted connection's file. The instance still holding it, if one
 * is open, keeps serving the calls its draining generation still runs, but no
 * later connection joins it, so a connection recreated under the same name
 * never reads the deleted database: a later open of `databasePath` waits for
 * it to close. Until `moveAside` succeeds, an open of the path runs it first
 * (after any retired instance closes), and is refused when it fails. An open
 * of the file in flight is waited for first, so the instance it registers is
 * retired too. Returns what forgets the pending move once the caller has
 * moved the file itself, and whether its move is still the pending one.
 *
 * `owner` names the deleted connection (its isolation root and name). When
 * the instance holding the file was opened for another connection (one
 * whose path reaches the same file, through a symlink or a name differing
 * only in case), the file is that connection's: nothing is retired or moved,
 * and `ownedByAnother` says so.
 */
export async function retireDuckDBFile(
   databasePath: string,
   moveAside: () => Promise<void>,
   owner?: { root: string; connection: string },
): Promise<RetiredDuckDBFile> {
   const file = canonicalDuckDBFile(databasePath);
   if (!file) return { forget: () => {}, isCurrent: () => true };
   await pendingOpens.get(file)?.catch(() => undefined);
   const open = openFiles.get(file);
   if (open && isLive(open)) {
      if (owner && heldForAnother(open.scope, owner)) {
         return {
            forget: () => {},
            isCurrent: () => false,
            ownedByAnother: true,
         };
      }
      retiredInstances.add(open.activeDB);
   }
   pendingMoves.set(file, moveAside);
   return {
      forget: () => {
         if (pendingMoves.get(file) === moveAside) pendingMoves.delete(file);
      },
      isCurrent: () => pendingMoves.get(file) === moveAside,
   };
}

/** Whether an instance opened for `scope` serves a connection other than `owner`; an unscoped one names no connection, so it is not known to. */
function heldForAnother(
   scope: string,
   owner: { root: string; connection: string },
): boolean {
   if (scope === UNSCOPED) return false;
   const held = describeScope(scope);
   return held.root !== owner.root || held.connection !== owner.connection;
}

/** A retired file's pending move, as {@link retireDuckDBFile} registered it. */
export interface RetiredDuckDBFile {
   /** The live instance holding the file serves another connection: nothing was retired, and the caller must not move the file. */
   ownedByAnother?: boolean;
   /** Drop the pending move: the caller moved the file itself. */
   forget(): void;
   /** Whether the move is still pending: not yet run by a reopen, and not superseded by a later retirement of the same path. */
   isCurrent(): boolean;
}

/** Tie a connection's handle to `activeDB`, the instance its open joined (a dead one has left the share key), so a fatal error marks that instance only. */
function bindHandle(
   connection: DuckDBConnectionInternals,
   activeDB: DuckDBActiveInstance | undefined,
): void {
   const wrapper = connection as unknown as DuckDBConnection;
   const handle = connection.connection;
   if (!handle) return;
   if (!dbDuckDBBindingFieldsMatch(wrapper)) {
      // `shareKey` is an instance field, so only a connection shows it missing.
      if (!bindingWarned) {
         bindingWarned = true;
         logger.warn(
            "DuckDB death detection is off (a fatal error is not noticed): @malloydata/db-duckdb's activeDBs or shareKey changed shape",
         );
      }
      return;
   }
   if (activeDB?.connections.includes(handle as never)) {
      bindDuckDBHandle(
         wrapper,
         handle,
         activeDB,
         isMotherDuckDatabasePath(connection.normalized.databasePath),
      );
   }
}

/**
 * Hold `shared` open with a placeholder in its connection list, for `owner`.
 * Malloy adds a joining connection to that list only after
 * `instance.connect()` resolves, so without one the last other connection
 * detaching meanwhile closes the instance under the pending connect: DuckDB
 * frees the database the connect is using, and the process segfaults. The
 * same holds for a call still running on the last wrapper to detach. Returns
 * the release: whether the instance is still open afterwards; when nothing
 * else holds it, it is released, as the last detach would have.
 */
function pinInstance(
   shared: DuckDBActiveInstance,
   owner: object,
): () => boolean {
   const pin = {} as DuckDBActiveInstance["connections"][number];
   // A session pool's lost-catalog check counts its own joining member's pin
   // as its own (duckDBInstanceHasHoldersOutside).
   recordInstancePin(pin, owner);
   shared.connections.push(pin);
   return (): boolean => {
      shared.connections = shared.connections.filter((c) => c !== pin);
      if (shared.connections.length > 0) return true;
      // A dead instance is closed by the death module, which waits for its handles.
      if (isDeadDuckDBInstance(shared)) releaseDeadInstanceIfIdle(shared);
      else releaseInstance(shared);
      return false;
   };
}

/**
 * Run `connect`, a connection's `init()` joining `shared`, while a placeholder
 * ({@link pinInstance}) holds the instance open. Resolves whether the
 * instance is still open afterwards.
 */
function pinnedWhile(
   shared: DuckDBActiveInstance,
   connect: () => Promise<void>,
   owner: object,
): Promise<boolean> {
   const unpin = pinInstance(shared, owner);
   return connect().then(unpin, (error: unknown) => {
      unpin();
      throw error;
   });
}

/**
 * The isolation scope key of `connection`, taken from the construction scope
 * ({@link withDuckDBIsolationScope}) on its first open, which its constructor
 * runs, and kept for its later reopens. A scoped connection's share key also
 * names its scope, so connections in different scopes look up different
 * instances even when db-duckdb's share keys collide.
 */
function scopeKeyOf(connection: DuckDBConnectionInternals): string {
   const known = connectionScopes.get(connection);
   if (known !== undefined) return known;
   const scope = constructionScope.getStore();
   const key =
      scope === undefined
         ? UNSCOPED
         : JSON.stringify([
              scope.owner,
              scope.root,
              connection.name ?? "",
              scope.kind,
           ]);
   connectionScopes.set(connection, key);
   if (scope?.current) connectionCurrent.set(connection, scope.current);
   if (scope !== undefined) {
      connection.shareKey = `${connection.shareKey}:scope:${sha256Hex(key)}`;
      if (scope.era) connection.shareKey += `:era:${scope.era}`;
   }
   return key;
}

/**
 * Whether a connection in `scope` may join `activeDB`: the instance was opened
 * for the same scope. One whose open has not yet recorded its scope was found
 * under the joining connection's own share key, which names the scope.
 */
function scopeMatches(activeDB: DuckDBActiveInstance, scope: string): boolean {
   const recorded = instanceScopes.get(activeDB);
   return recorded === undefined || recorded === scope;
}

/** Record the scope of the instance `connection` opened, if it opened one. */
function recordScope(
   connection: DuckDBConnectionInternals,
   scope: string,
): void {
   const activeDB = DuckDBConnection.activeDBs[connection.shareKey];
   if (!activeDB || connection.setupError) return;
   // A fresh open under another key or file brings the connection back, whatever an old key still refuses; a retired generation's does not.
   if (isCurrentConnection(connection)) heldDownScopes.delete(scope);
   if (!instanceScopes.has(activeDB)) {
      instanceScopes.set(activeDB, scope);
      for (const listener of [...instanceOpenedListeners]) {
         try {
            listener(connection);
         } catch {
            // Telemetry: a listener never fails the open.
         }
      }
   }
}

/** Who hears of each instance opened, by the connection that opened it. */
const instanceOpenedListeners: Array<(connection: object) => void> = [];

/**
 * Call `listener` with the connection that opened each new instance, once per
 * instance: a connection that joins an open instance is not heard of. Returns
 * the unsubscribe.
 */
export function onDuckDBInstanceOpened(
   listener: (connection: object) => void,
): () => void {
   instanceOpenedListeners.push(listener);
   return () => {
      const at = instanceOpenedListeners.indexOf(listener);
      if (at >= 0) instanceOpenedListeners.splice(at, 1);
   };
}

/**
 * Point `connection` at an instance of its own: the one cached under its share
 * key was opened for another scope.
 */
function openPrivately(connection: DuckDBConnectionInternals): void {
   logger.warn(
      "A DuckDB share key matched an instance opened for another environment, package or connection; opening a private instance",
   );
   connection.shareKey = `${connection.shareKey}:private:${++privateInstances}`;
}

/**
 * Whose attachment records `connectionName` on `connection`'s instance are:
 * its isolation scope, which names the connection, or the name alone for a
 * connection built outside any scope.
 */
function attachmentOwner(connection: unknown, connectionName: string): string {
   const scope = connectionScopes.get(connection as object);
   return scope === undefined || scope === UNSCOPED
      ? `${UNSCOPED}:${connectionName}`
      : scope;
}

/** Put `scope` back on the held-down list for a lookup refused at its down key, unless the lookup is a retired generation's. */
function listIfCurrent(
   connection: object,
   scope: string,
   source: HeldDownSource,
): void {
   if (isCurrentConnection(connection)) heldDownScopes.set(scope, { source });
}

/** Whether `connection` belongs to a generation that still serves ({@link DuckDBIsolationScope.current}); one built outside a generation always does. */
function isCurrentConnection(connection: object): boolean {
   return connectionCurrent.get(connection)?.() !== false;
}

/** Why a connection is held down. */
type HeldDownSource = "abandoned_cap" | "file_instance" | "drain_overdue";

/** A connection held down, as its isolation scope names it: until the server restarts, or sooner for a drain that ends or a fresh open that an edit brings. */
export interface HeldDownConnection {
   owner: DuckDBIsolationScope["owner"] | typeof UNSCOPED;
   root: string;
   connection: string;
   kind: string;
}

/** The scope a scope key names. */
function describeScope(scope: string): HeldDownConnection {
   if (scope === UNSCOPED) {
      return { owner: UNSCOPED, root: "", connection: "", kind: "" };
   }
   const [owner, root, connection, kind] = JSON.parse(scope) as [
      HeldDownConnection["owner"],
      string,
      string,
      string,
   ];
   return { owner, root, connection, kind };
}

/**
 * Whether `connection` was built for a storage destination: inside a
 * {@link withDuckDBIsolationScope} whose owner is `destination`, as every
 * member of a destination's session pool is. False for a connection that has
 * not opened yet, and for every connection when the db-duckdb internals this
 * module patches have changed shape ({@link dbDuckDBInternalsMatch}).
 */
export function isStorageDestinationConnection(connection: unknown): boolean {
   const scope = connectionScopes.get(connection as object);
   return scope !== undefined && describeScope(scope).owner === "destination";
}

/** Every owner {@link openDuckDBInstancesByOwner} reports, so each has a series even at 0. */
const INSTANCE_OWNERS: readonly (
   | DuckDBIsolationScope["owner"]
   | typeof UNSCOPED
)[] = ["environment", "destination", "package", "session", UNSCOPED];

/**
 * The open DuckDB instances of this thread, each counted once whatever
 * aliases it is cached under, by the owner of the isolation scope it was
 * opened for (`unscoped` for one opened outside any). Every owner is in the
 * map, at 0 when it has none. Every package sandbox is counted: package loads
 * run in worker threads, but those own no DuckDB instance and look every
 * connection up through the main thread (package_load_worker.ts), so a
 * package's sandbox is opened here. A storage destination's instances live in
 * the main thread too. Publisher's own metadata store is not a db-duckdb
 * instance and is not counted.
 *
 * Read at every metrics scrape, so it never throws: when db-duckdb's
 * instance cache is not where this module expects it, every owner reads 0.
 */
export function openDuckDBInstancesByOwner(): Map<string, number> {
   const counts = new Map<string, number>(
      INSTANCE_OWNERS.map((owner) => [owner, 0]),
   );
   for (const { owner } of openDuckDBInstances()) {
      counts.set(owner, (counts.get(owner) ?? 0) + 1);
   }
   return counts;
}

/**
 * The open DuckDB instances of this thread, each once whatever aliases it is
 * cached under, with the owner of the isolation scope it was opened for, as
 * {@link openDuckDBInstancesByOwner} counts them. Empty when db-duckdb's
 * instance cache is not where this module expects it. Never throws.
 */
export function openDuckDBInstances(): {
   activeDB: DuckDBActiveInstance;
   owner: HeldDownConnection["owner"];
}[] {
   if (!hasActiveDBs()) return [];
   try {
      return [...new Set(Object.values(DuckDBConnection.activeDBs))].map(
         (activeDB) => {
            const scope = instanceScopes.get(activeDB);
            return {
               activeDB,
               owner:
                  scope === undefined ? UNSCOPED : describeScope(scope).owner,
            };
         },
      );
   } catch {
      return [];
   }
}

/** The owner of the isolation scope `activeDB` was opened for, out of the cache or not (`unscoped` for none). */
export function duckDBInstanceOwner(activeDB: DuckDBActiveInstance): string {
   const scope = instanceScopes.get(activeDB);
   return scope === undefined ? UNSCOPED : describeScope(scope).owner;
}

/**
 * Hold `activeDB` open for a reader's own native connection, as a joining
 * open is held ({@link pinInstance}): a connect or statement racing the last
 * detach's close would use a freed database. Undefined, and nothing held, when
 * the instance is already closing (no connection left on it). The release
 * closes the instance if nothing else holds it, as the last detach would
 * have.
 */
export function holdDuckDBInstanceOpen(
   activeDB: DuckDBActiveInstance,
   owner: object,
): (() => void) | undefined {
   if (activeDB.connections.length === 0) return undefined;
   const unpin = pinInstance(activeDB, owner);
   return () => {
      unpin();
   };
}

/** The connections no lookup reopens for now, each once: the record `EnvironmentStore.getUnrecoverable` maps to the list `/status` and strict liveness read. */
export function heldDownConnections(): HeldDownConnection[] {
   return [...heldDownScopes.keys()].map(describeScope);
}

/** Test seam: forget every listed connection (the refused keys and files stay refused). */
export function resetHeldDownConnectionsForTests(): void {
   assertTestSeam("resetHeldDownConnectionsForTests");
   heldDownScopes.clear();
   setupCrashes.clear();
}

/** List the connection `dead` took down, and log it once per dead instance: the scope names it, where a bare count cannot. A drain's hold ends with the drain, so it never replaces one only a restart or an edit ends. */
function holdDown(
   dead: DuckDBActiveInstance,
   scope: string,
   source: HeldDownSource,
): void {
   const held = heldDownScopes.get(scope);
   if (source !== "drain_overdue" || !held || held.source === "drain_overdue") {
      heldDownScopes.set(
         scope,
         source === "drain_overdue" ? { source, dead } : { source },
      );
   }
   if (lostLogged.has(dead)) return;
   lostLogged.add(dead);
   logger.error(
      source === "drain_overdue"
         ? "A DuckDB connection is refused until the instance draining on its file closes"
         : "A DuckDB connection is down until the server restarts; an edit that opens it under a new file or share key frees it, a refused one stays refused",
      {
         code: "duckdb_instance_unrecoverable",
         source,
         ...describeScope(scope),
         instance: duckDBInstanceId(undefined, dead.instance),
      },
   );
}

/** The key a connection's setup crash is latched under: its environment or package, its name, and a digest of its whole config, so an edit of it, and only of it, changes the key. */
export function setupCrashKey(
   scope: Pick<HeldDownConnection, "owner" | "root" | "connection">,
   configDigest: string,
): string {
   return JSON.stringify([
      scope.owner,
      scope.root,
      scope.connection,
      configDigest,
   ]);
}

/** Log that `scope`'s own setup crashed its database engine, with the error type only: a message can quote a value. */
export function logSetupCrash(
   scope: HeldDownConnection,
   fatalType: "INTERNAL" | "FATAL",
): void {
   logger.error(
      scope.owner === "package"
         ? "A package's DuckDB sandbox setup crashed its database engine; its lookups fail until the package is loaded again"
         : "A DuckDB connection's own setup crashed its database engine; requests for it fail until its configuration is edited or the server restarts",
      { code: "duckdb_connection_setup_crashed", fatalType, ...scope },
   );
}

/** Latch the crash `killer` caused: no lookup runs the connection's setup again until its config changes. Logs once per key. */
export function latchSetupCrash(
   key: string,
   scope: HeldDownConnection,
   killer: Error,
): void {
   if (setupCrashes.has(key)) return;
   const fatalType = fatalErrorType(killer);
   setupCrashes.set(key, { fatalType, connection: scope.connection });
   logSetupCrash(scope, fatalType);
}

/** The refusal for a connection whose setup crash is latched under `key`, if it is. */
export function setupCrashOf(
   key: string,
): ConnectionSetupCrashedError | undefined {
   const crash = setupCrashes.get(key);
   return crash === undefined
      ? undefined
      : new ConnectionSetupCrashedError(crash.fatalType, crash.connection);
}

/**
 * Forget an instance the last sharer closed: drop every alias to it, or a
 * later connection would reuse a closed instance.
 */
function dropAliases(activeDB: DuckDBActiveInstance): void {
   for (const [key, value] of Object.entries(DuckDBConnection.activeDBs)) {
      if (value === activeDB) delete DuckDBConnection.activeDBs[key];
   }
   for (const [file, open] of openFiles) {
      if (open.activeDB === activeDB) openFiles.delete(file);
   }
   // Its attachments closed with it.
   for (const [owner, record] of attachmentsOn.get(activeDB) ?? []) {
      if (record.databases.size > 0) countAttachmentOwner(owner, -1);
   }
   attachmentsOn.delete(activeDB);
   const dir = secretDirectoryOf.get(activeDB);
   if (dir !== undefined) {
      secretDirectoryOf.delete(activeDB);
      removeInstanceSecretDirectory(dir);
   }
}

/**
 * Give the secret directory `connection`'s open created to the instance it
 * opened (`registered`), or to the connection itself when it owns its
 * instance (shareable mode), so the directory goes when the instance closes.
 * An open that left no instance of its own removes it at once.
 */
function keepSecretDirectory(
   connection: DuckDBConnectionInternals,
   registered: DuckDBActiveInstance | undefined,
): void {
   const dir = openedSecretDirectory.get(connection);
   if (dir === undefined) return;
   openedSecretDirectory.delete(connection);
   const handle = connection.connection;
   if (handle && connection.normalized.effectiveShareable) {
      secretDirectoryOf.set(connection, dir);
   } else if (handle && registered?.connections.includes(handle as never)) {
      secretDirectoryOf.set(registered, dir);
   } else {
      removeInstanceSecretDirectory(dir);
   }
}

/** Close an instance nothing holds any more, and forget it. */
function releaseInstance(activeDB: DuckDBActiveInstance): void {
   try {
      activeDB.instance.closeSync();
   } catch {
      // Best effort, as db-duckdb's own cleanup: a close that fails leaves
      // nothing this module can recover.
   }
   dropAliases(activeDB);
}

/**
 * `options` with `threads` set to the configured cap (PUBLISHER_DUCKDB_THREADS)
 * when the connection set none, and `async_threads` following the instance's
 * `threads` ({@link withAsyncThreadsCap}); unchanged under `off` when the
 * connection set no `threads`.
 */
export function withThreadCap(
   options: Record<string, string>,
): Record<string, string> {
   const threads = getDuckDBThreads();
   if (options["threads"] === undefined && threads !== undefined) {
      options["threads"] = threads;
   }
   return withAsyncThreadsCap(options);
}

/**
 * `options` with the storage format Publisher's files are written in
 * ({@link DUCKDB_STORAGE_COMPATIBILITY_VERSION}), unless the connection set
 * its own.
 */
export function withStorageCompatibility(
   options: Record<string, string>,
): Record<string, string> {
   if (options["storage_compatibility_version"] === undefined) {
      options["storage_compatibility_version"] =
         DUCKDB_STORAGE_COMPATIBILITY_VERSION;
   }
   return options;
}

/**
 * `options` with the memory bounds every instance opens with, each only when
 * the connection set none: `memory_limit` ({@link getDuckDBMemoryLimit}, unset
 * under `off`) and the allocator's bulk-deallocation flush threshold. Set at
 * open because an instance Malloy locks as it opens (a package sandbox, an
 * environment connection with setupSQL) takes no `SET` afterwards, so the
 * session funnel cannot reach it.
 */
// MALLOY-GAP(unfiled): DuckDBConnectionOptions passthrough for DuckDB instance options (allocator_bulk_deallocation_flush_threshold); set through the patched private buildInstanceOptions until then
export function withInstanceMemoryBounds(
   options: Record<string, string>,
): Record<string, string> {
   const memoryLimit = getDuckDBMemoryLimit();
   if (options["memory_limit"] === undefined && memoryLimit !== undefined) {
      options["memory_limit"] = memoryLimit;
   }
   if (options["allocator_bulk_deallocation_flush_threshold"] === undefined) {
      options["allocator_bulk_deallocation_flush_threshold"] =
         getDuckDBBulkDeallocationFlushThreshold();
   }
   return options;
}

/**
 * Whether `@malloydata/db-duckdb` still has the internals this module patches:
 * an instance cache keyed by share key, and the per-connection `init` and
 * `detachInstance` it wraps.
 */
export function dbDuckDBInternalsMatch(): boolean {
   const proto = DuckDBConnection.prototype as unknown as Partial<
      Record<keyof DuckDBConnectionInternals, unknown>
   >;
   return (
      typeof proto.init === "function" &&
      typeof proto.close === "function" &&
      typeof proto.detachInstance === "function" &&
      typeof proto.buildInstanceOptions === "function" &&
      typeof proto.setupOnce === "function" &&
      typeof proto.applyFinalBaseline === "function" &&
      hasActiveDBs()
   );
}

/** The shared instance a connection is on, if it holds one. */
function activeDBOf(connection: unknown): DuckDBActiveInstance | undefined {
   const shareKey = (connection as Partial<DuckDBConnectionInternals>).shareKey;
   return shareKey ? DuckDBConnection.activeDBs[shareKey] : undefined;
}

/** One database a connection ATTACHed, as {@link AttachmentRecord} holds it. */
export interface RecordedAttachment {
   /** A digest of the settings it was attached with. */
   digest: string;
   /** Its `type`, which names the secret its attach created. */
   type: string;
}

/** What one connection has ATTACHed on an instance. */
export interface AttachmentRecord {
   /**
    * The connection generation (environment config build) that wrote it. An
    * older generation, still draining, never rewrites a newer one's record:
    * it would put back the settings an edit replaced.
    */
   generation: number;
   /** By attached name. */
   databases: ReadonlyMap<string, RecordedAttachment>;
}

/**
 * What a generation of `connectionName` ATTACHed on the instance `connection`
 * is on, or undefined when none has attached anything there in this process.
 *
 * A connection edit keeps the instance (the file stays open, and an edit to
 * the attached databases alone does not even change the share key), so its
 * attachments outlive the generation that made them. A new generation
 * re-ATTACHes each database whose settings changed and DETACHes each one it
 * no longer declares; skipping an already-attached name would keep serving
 * the old credentials, project or host after an edit, and keep a removed
 * attachment queryable, until a restart.
 */
export function recordedAttachments(
   connection: unknown,
   connectionName: string,
): AttachmentRecord | undefined {
   const activeDB = activeDBOf(connection);
   if (!activeDB) return undefined;
   return attachmentsOn
      .get(activeDB)
      ?.get(attachmentOwner(connection, connectionName));
}

/**
 * Whether any generation of `connectionName`, in `connection`'s isolation
 * scope, has ATTACHed a database in this process, so a generation that
 * declares none still has some to detach.
 */
export function mayHoldAttachments(
   connection: unknown,
   connectionName: string,
): boolean {
   return ownersWithAttachments.has(
      attachmentOwner(connection, connectionName),
   );
}

/** Record what `connectionName` has ATTACHed on its instance. */
export function recordAttachments(
   connection: unknown,
   connectionName: string,
   record: AttachmentRecord,
): void {
   const activeDB = activeDBOf(connection);
   if (!activeDB) return;
   let byConnection = attachmentsOn.get(activeDB);
   if (!byConnection) {
      byConnection = new Map();
      attachmentsOn.set(activeDB, byConnection);
   }
   const owner = attachmentOwner(connection, connectionName);
   const held = (byConnection.get(owner)?.databases.size ?? 0) > 0;
   const holds = record.databases.size > 0;
   byConnection.set(owner, {
      generation: record.generation,
      databases: new Map(record.databases),
   });
   if (holds !== held) countAttachmentOwner(owner, holds ? 1 : -1);
}

/**
 * Run `attach` once no other attach run of `connectionName` on the instance
 * `connection` is in progress. Two generations attaching at once would each
 * read the record before the other wrote it, and the slower ATTACH would win
 * with whichever settings it carried. The connection must be open (its
 * instance known); one that holds no shared instance runs at once.
 */
export function serializeAttachRun<T>(
   connection: unknown,
   connectionName: string,
   attach: () => Promise<T>,
): Promise<T> {
   const activeDB = activeDBOf(connection);
   if (!activeDB) return attach();
   let runs = attachRuns.get(activeDB);
   if (!runs) {
      runs = new Map();
      attachRuns.set(activeDB, runs);
   }
   const owner = attachmentOwner(connection, connectionName);
   const before = runs.get(owner) ?? Promise.resolve();
   const run = before.then(attach, attach);
   const settled = run.catch(() => {});
   runs.set(owner, settled);
   void settled.then(() => {
      if (runs.get(owner) === settled) runs.delete(owner);
   });
   return run;
}

/** Test seam: the isolation scope key `connection` opened in. */
export function duckDBIsolationScopeKeyForTesting(
   connection: unknown,
): string | undefined {
   assertTestSeam("duckDBIsolationScopeKeyForTesting");
   return connectionScopes.get(connection as object);
}

/** Test seam: how many connections hold attachment records on open instances. */
export function attachmentOwnerCountForTesting(): number {
   assertTestSeam("attachmentOwnerCountForTesting");
   return ownersWithAttachments.size;
}

/** Test seam: the files this process holds open through shared instances. */
export function openDuckDBFilesForTesting(): string[] {
   assertTestSeam("openDuckDBFilesForTesting");
   for (const [file, open] of openFiles) {
      if (!isLive(open)) openFiles.delete(file);
   }
   return [...openFiles.keys()];
}

/** Test seam: the files whose dead instance has not closed yet. */
export function deadDuckDBFilesForTesting(): string[] {
   assertTestSeam("deadDuckDBFilesForTesting");
   return [...deadFiles.keys()];
}

/** Test seam: shorten how long a close waits for an open; undefined resets. */
export function setDuckDBCloseWaitMsForTesting(ms: number | undefined): void {
   assertTestSeam("setDuckDBCloseWaitMsForTesting");
   closeWaitMs = ms ?? CLOSE_WAIT_MS;
}

/** Test seam: shorten how long a locked reopen waits; undefined resets. */
export function setDuckDBLockedReopenWaitMsForTesting(
   ms: number | undefined,
): void {
   assertTestSeam("setDuckDBLockedReopenWaitMsForTesting");
   lockedReopenWaitMs = ms ?? LOCKED_REOPEN_WAIT_MS;
}

/** Whether the instance `open` names is released within `ms`. */
async function releasedWithin(open: OpenFile, ms: number): Promise<boolean> {
   const deadline = Date.now() + ms;
   while (isLive(open)) {
      if (Date.now() >= deadline) return false;
      await new Promise<void>((resolve) => {
         const timer = setTimeout(resolve, 100);
         (timer as { unref?: () => void }).unref?.();
      });
   }
   return true;
}

/** How `dead` ended within `ms`: closed, abandoned, or still draining. */
async function closeOutcomeWithin(
   dead: DuckDBActiveInstance,
   ms: number,
): Promise<"closed" | "abandoned" | "pending"> {
   const closed = deadInstanceClosed(dead);
   return (await settlesWithin(closed, ms)) ? closed : "pending";
}

/** What a statement on a closed connection is told: as `setup()` tells it. */
function closedRefusal(connection: DuckDBConnectionInternals): Error {
   return isInvalidatedDuckDBConnection(
      connection as unknown as DuckDBConnection,
   )
      ? new DuckDBInstanceReplacingError()
      : new Error(`DuckDB connection "${connection.name}" is closed`);
}

/** Whether `promise` settles, either way, within `ms`. */
function settlesWithin(
   promise: Promise<unknown>,
   ms: number,
): Promise<boolean> {
   let timer: ReturnType<typeof setTimeout> | undefined;
   const timeout = new Promise<boolean>((resolve) => {
      timer = setTimeout(resolve, ms, false);
      (timer as { unref?: () => void }).unref?.();
   });
   return Promise.race([
      promise.then(
         () => true,
         () => true,
      ),
      timeout,
   ]).finally(() => clearTimeout(timer));
}
