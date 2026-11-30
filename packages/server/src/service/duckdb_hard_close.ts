// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Hard close: release a retired DuckDB connection's native database at once,
 * not whenever a JS garbage collection happens to finalize it.
 *
 * `@malloydata/db-duckdb`'s `close()` only decrements a refcount
 * (`detachInstance` → `closeSync`). The node-api `Connection` it held keeps
 * its C++ `ClientContext`, and with it the whole database: its thread pool,
 * its buffers, an attached DuckLake and that lake's Postgres metadata
 * connection. All of it lives until a GC finalizes the JS handle, so churn
 * (an environment deleted and created, a package unloaded and reloaded) grows
 * native memory and threads by the instance between collections: a sandbox
 * loop measured 2.7 GiB and about 700 threads within 30 s.
 *
 * The fix is `disconnectSync()` on that handle after `close()`, which build
 * sessions use too (createIsolatedBuildSession). db-duckdb cannot do it
 * unconditionally: upstream reverted it (PR #2793) because work still running
 * on the handle crashed (SIGSEGV, `bad_weak_ptr`). So this module disconnects
 * only a handle it can prove idle:
 *
 * - Closed. After `close()` the wrapper is poisoned: `setup()` throws and its
 *   handle is nulled, so no new native work can start on it. A model or served
 *   copy memoized against the wrapper fails cleanly ("is closed"), exactly as
 *   it does after today's refcount close, or with the retryable refusal when
 *   the wrapper's instance died.
 * - Drained. Every native use goes through `runDuckDBQuery` or
 *   `runSQLStream`, which this module counts per wrapper. The disconnect runs
 *   when the count is zero: at once, or when the last call in flight settles.
 *   A stream its reader abandons (never finished, never returned) never
 *   settles, so that handle is left to the GC, which is today's behaviour.
 *
 * Anything that cannot be proven (db-duckdb's internals changed shape, the
 * shareable mode that never detaches, a handle nobody captured) falls back to
 * the refcount close. Nothing here throws.
 *
 * An INTERNAL or FATAL error invalidates the whole shared instance, not the
 * statement. This module marks that instance dead on the failing statement,
 * and at the disconnect decides per instance: every handle is disconnected and
 * the instance closed, except that disconnecting (or collecting) a handle with
 * a transaction open against a non-native catalog (DuckLake, Postgres, any
 * ATTACH, MotherDuck) aborts the process, so such an instance is abandoned, its
 * handles held for good. DuckDB's own storage rolls back cleanly, so a plain
 * instance is closed and its file reopens with the committed rows. The death
 * also interrupts each call in flight on the instance and closes every wrapper
 * still bound to it, so it drains at once instead of waiting for each holder's
 * release.
 *
 * Callers say which connections Publisher owns ({@link ownDuckDBConnection})
 * and release them through {@link closeMalloyConfig} or
 * {@link hardCloseOwnedDuckDBConnections}; a connection nobody owns is
 * hard-closed only when its instance dies.
 *
 * Serving instances keep database invalidation on, unlike build sessions: a
 * shared, file-backed instance with a sibling already running must not go on
 * serving after a FATAL I/O error on the user's file.
 *
 * Upstream fix: db-duckdb's `activeDBs` hands a new connect an invalidated
 * instance; that belongs in malloydata/malloy. A release with it removes the
 * share-key and dead-file handling in duckdb_instance_sharing.ts, not this
 * module's hard close or abandon rule.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection, MalloyConfig } from "@malloydata/malloy";
import { DuckDBInstanceReplacingError } from "../errors";
import { markUnrecoverable } from "../liveness";
import { logger } from "../logger";
import { errorCodeOf } from "../error_code";
import {
   DUCKDB_FATAL_ERROR,
   DUCKDB_INVALIDATED_ERROR,
   fatalErrorType,
} from "./duckdb_fatal";
import {
   duckDBInstanceId,
   firstDuckDBWord,
   tokenizeDuckDBSQL,
} from "./duckdb_lockdown";
import { DUCKDB_STATEMENT_SEPARATOR } from "./single_select";

/** The node-api handle, as far as this module touches it. */
interface NativeConnection {
   disconnectSync(): void;
   interrupt(): void;
}

/**
 * `@malloydata/db-duckdb`'s record of one shared instance and the handles on
 * it, as far as this module reads it.
 */
export interface DuckDBActiveInstance {
   instance: { closeSync(): void };
   connections: object[];
}

/** What this module reads and wraps on a `DuckDBConnection`. */
interface Internals {
   connection: NativeConnection | null;
   closed: boolean;
   buildInstanceOptions(): Record<string, string>;
   setup(): Promise<void>;
   runDuckDBQuery(sql: string): Promise<unknown>;
   runSQLStream(sql: string, options?: unknown): AsyncIterableIterator<unknown>;
   detachInstance(): void;
}

/** Native calls running per wrapper. */
const inFlight = new WeakMap<object, number>();
/** The disconnect waiting for a wrapper's calls to drain. */
const onDrained = new WeakMap<object, () => void>();
/** The handle a wrapper held when it last detached (closed or idled). */
const detachedHandle = new WeakMap<object, NativeConnection>();
/** The handle a wrapper detached with while calls were in flight, kept past its hard close until they settle, so a failing stream still names it. */
const lastDetachedHandle = new WeakMap<object, NativeConnection>();
/** The DuckDB connections each owner (a MalloyConfig) created. */
const ownedBy = new WeakMap<object, Set<DuckDBConnection>>();
/** Owners already released: a connection they create later is never freed. */
const releasedOwners = new WeakSet<object>();
/**
 * Closed connections whose hard close found no handle yet: an open still in
 * flight when the close timed out (duckdb_instance_sharing.ts), which detaches
 * its handle only once it settles.
 */
const awaitingHandle = new WeakSet<object>();
/**
 * Notes a deferred connection collected before its calls drained (a stream its
 * reader abandoned): its handle was left to the GC after all.
 */
const neverDrained = new FinalizationRegistry<string>((name) => {
   logger.debug(
      "A retired DuckDB connection was collected with a call still in flight; its native database was freed by the GC, not the hard close",
      { connection: name },
   );
});

let installed = false;
let available = false;

/**
 * Where a connection's hard close stands: skipped (still open, or no handle
 * yet), deferred (waiting for its calls to drain), disconnected, abandoned (its
 * instance died with a transaction possibly open on a catalog, so the handle is
 * kept), or failed.
 */
export type HardCloseOutcome =
   | "skipped"
   | "deferred"
   | "disconnected"
   | "abandoned"
   | "failed";

const outcomes = new WeakMap<object, HardCloseOutcome>();

/**
 * The latest outcome of `connection`'s hard close, or undefined if none was
 * requested. Per connection, so a reader is never confused by another
 * connection retired meanwhile.
 */
export function hardCloseOutcome(
   connection: DuckDBConnection,
): HardCloseOutcome | undefined {
   return outcomes.get(connection);
}

/**
 * Every member of db-duckdb's `DuckDBConnection` and `DuckDBCommon`
 * prototypes, as of the version this module was written against. The in-flight
 * count is only a proof if `runDuckDBQuery` and `runSQLStream` are the sole
 * paths to the native handle, so a release that adds a member (an Arrow read,
 * a prepared statement) could open a path the count misses and race a
 * disconnect. Any difference turns the hard close off; duckdb_hard_close.spec.ts
 * fails on the upgrade, to be re-audited and the lists updated.
 */
const DUCKDB_CONNECTION_MEMBERS = [
   "applyFinalBaseline",
   "attachIfShareable",
   "buildInstanceOptions",
   "close",
   "constructor",
   "detachInstance",
   "detachShareableFile",
   "getDigest",
   "idle",
   "init",
   "loadBaselineExtensions",
   "loadExtension",
   "runDuckDBQuery",
   "runSQLStream",
   "setup",
   "setupOnce",
   "shouldApplyEnableExternalAccessAtOpenTime",
];
const DUCKDB_COMMON_MEMBERS = [
   "canPersist",
   "canStream",
   "constructor",
   "dialectName",
   "estimateQueryCost",
   "fetchSelectSchema",
   "fetchTableSchema",
   "fillStructDefFromTypeMap",
   "isPool",
   "manifestTemporaryTable",
   "readQueryOptions",
   "runRawSQL",
   "runSQL",
   "schemaFromQuery",
   "test",
];

function sameMembers(proto: object, expected: readonly string[]): boolean {
   const actual = Object.getOwnPropertyNames(proto).sort();
   return (
      actual.length === expected.length &&
      actual.every((name, i) => name === expected[i])
   );
}

/**
 * Whether db-duckdb's connection classes have exactly the members this module
 * was audited against. duckdb_statement_gate.ts relies on the same audit,
 * assuming `setup()` runs before its gate and setup statements go through
 * `runDuckDBQuery`, and must not also depend on `activeDBs`.
 */
export function dbDuckDBConnectionMembersMatch(): boolean {
   const proto = DuckDBConnection.prototype;
   const common = Object.getPrototypeOf(proto) as object | null;
   return (
      common !== null &&
      sameMembers(proto, DUCKDB_CONNECTION_MEMBERS) &&
      sameMembers(common, DUCKDB_COMMON_MEMBERS)
   );
}

/** Whether the hard close and its death binding can install: the audited members, and the `activeDBs` the binding reads. Checked once at install; a mismatch leaves every close a refcount close. */
export function dbDuckDBHardCloseInternalsMatch(): boolean {
   return dbDuckDBConnectionMembersMatch() && hasActiveDBs();
}

function hasActiveDBs(): boolean {
   const activeDBs = (DuckDBConnection as unknown as { activeDBs?: unknown })
      .activeDBs;
   return typeof activeDBs === "object" && activeDBs !== null;
}

/**
 * Whether the two fields that tie a handle to its instance are where this
 * module expects them: the static `activeDBs`, and `shareKey` on `connection`
 * (an instance field, so only a connection shows it). Without them a handle is
 * never bound and an invalidated instance goes unnoticed.
 */
export function dbDuckDBBindingFieldsMatch(connection: object): boolean {
   return (
      hasActiveDBs() &&
      typeof (connection as { shareKey?: unknown }).shareKey === "string"
   );
}

function enter(connection: object): void {
   inFlight.set(connection, (inFlight.get(connection) ?? 0) + 1);
}

function exit(connection: object): void {
   const count = (inFlight.get(connection) ?? 1) - 1;
   inFlight.set(connection, count);
   if (count > 0) return;
   // Held only for an in-flight call's catch: a closed wrapper a model keeps must not keep its handle, and so its instance, alive.
   lastDetachedHandle.delete(connection);
   const drained = onDrained.get(connection);
   if (drained) {
      onDrained.delete(connection);
      drained();
   }
}

/**
 * What a call does to the transaction on its handle: the last verb wins, and
 * `opened` is whether any statement began one. `attaches` is whether any
 * statement attached a catalog.
 */
interface TransactionEffect {
   effect: "opens" | "closes" | "none";
   opened: boolean;
   attaches: boolean;
}
const NO_EFFECT: TransactionEffect = {
   effect: "none",
   opened: false,
   attaches: false,
};
const OPENS_TRANSACTION = new Set(["begin", "start"]);
const CLOSES_TRANSACTION = new Set(["commit", "end", "rollback", "abort"]);
const ATTACHES = "attach";
/** DuckDB's whole answer to a COMMIT or ROLLBACK with nothing open. */
const NO_TRANSACTION =
   /^TransactionContext Error: cannot (commit|rollback) - no transaction is active$/;

function startsWithTrackedVerb(sql: string): boolean {
   const word = firstDuckDBWord(sql);
   return (
      word !== undefined &&
      (OPENS_TRANSACTION.has(word) ||
         CLOSES_TRANSACTION.has(word) ||
         word === ATTACHES)
   );
}

/**
 * What `sql` does to a transaction, and whether it attaches a catalog, read
 * from each statement's leading verb (ATTACH only ever runs as one). A single
 * statement that does not start with one (a CASE … END, a column named
 * "begin") is never lexed.
 */
export function transactionEffect(sql: string): TransactionEffect {
   if (!sql.includes(";") && !startsWithTrackedVerb(sql)) return NO_EFFECT;
   let effect: TransactionEffect["effect"] = "none";
   let opened = false;
   let attaches = false;
   let atStart = true;
   for (const token of tokenizeDuckDBSQL(sql)) {
      if (token.kind === "comment") continue;
      if (token.kind === "punct" && token.value === ";") {
         atStart = true;
      } else if (atStart) {
         atStart = false;
         if (token.kind !== "word") continue;
         if (OPENS_TRANSACTION.has(token.value)) {
            effect = "opens";
            opened = true;
         } else if (CLOSES_TRANSACTION.has(token.value)) {
            effect = "closes";
         } else if (token.value === ATTACHES) {
            attaches = true;
         }
      }
   }
   return effect === "none" && !attaches
      ? NO_EFFECT
      : { effect, opened, attaches };
}

/** The shared instance each native handle was opened on. */
const handleInstance = new WeakMap<object, DuckDBActiveInstance>();
/** The instance each wrapper was last bound to; still readable once `close()` has nulled its handle. */
const wrapperInstance = new WeakMap<object, DuckDBActiveInstance>();
/** Handles whose `disconnectSync` threw: nothing will disconnect them, and their native state is unknown. */
const failedDisconnects = new WeakSet<object>();
/** Whether a handle may hold an open transaction, as its statements last said. */
const mayHoldTransaction = new WeakMap<object, boolean>();
/** Wrappers opened with database invalidation off: a fatal error fails the statement and the instance lives. */
const invalidationOff = new WeakMap<object, boolean>();
/** Wrappers that ran an ATTACH, one that did so before binding included: its instance carries the catalog once bound. */
const attachingWrappers = new WeakSet<object>();
/** Instances that attached a non-native catalog, or open as one; never cleared, since a dead instance cannot say what it held. */
const carriesCatalog = new WeakSet<DuckDBActiveInstance>();

/** How a dead instance ended: closed, or kept for good because a handle may hold a transaction on a catalog. */
export type DeadInstanceOutcome = "closed" | "abandoned";

/** A dead instance and the handles on it that are not yet disconnected. */
interface DeadInstance {
   instance: DuckDBActiveInstance;
   handles: Set<object>;
   abandoned: boolean;
   closed: Promise<DeadInstanceOutcome>;
   resolveClosed(outcome: DeadInstanceOutcome): void;
}
let deadInstances = new WeakSet<DuckDBActiveInstance>();
/**
 * Dead instances held by strong references, with their handles: a handle with
 * a transaction open against a catalog aborts the process when it is
 * disconnected or garbage-collected, so it must outlive any chance of either
 * until it is known safe. An abandoned instance stays here for the life of the
 * process.
 */
const pinned = new Map<DuckDBActiveInstance, DeadInstance>();
/** Abandoned instances a spec reset took out of `pinned`; never cleared, since collecting them aborts the process. */
const abandonedForGood: DeadInstance[] = [];
const deathListeners: Array<(instance: DuckDBActiveInstance) => void> = [];
/**
 * Each instance's bound handles that are not yet disconnected, with their
 * wrappers (weakly, so a record never keeps a wrapper alive). A handle leaves
 * when it is disconnected, or when its wrapper detaches it idle with no
 * transaction possibly open; one that detaches mid-call or may hold a
 * transaction stays until its disconnect, so it is pinned if the instance dies.
 */
const boundHandles = new WeakMap<
   DuckDBActiveInstance,
   Map<object, WeakRef<object>>
>();

function forgetHandle(handle: object): void {
   const instance = handleInstance.get(handle);
   if (instance) boundHandles.get(instance)?.delete(handle);
}

function recordHandle(
   instance: DuckDBActiveInstance,
   handle: object,
   wrapper: object,
): void {
   let bound = boundHandles.get(instance);
   if (!bound) boundHandles.set(instance, (bound = new Map()));
   bound.set(handle, new WeakRef(wrapper));
}

/**
 * Tie a handle to the shared instance it opened on, and its wrapper to that
 * instance. Called when a connection's open settles with a live instance.
 * `catalogAtOpen` is whether DuckDB attached a catalog while opening it (a
 * MotherDuck path), which no statement shows.
 */
export function bindDuckDBHandle(
   wrapper: DuckDBConnection,
   handle: object,
   activeDB: DuckDBActiveInstance,
   catalogAtOpen: boolean,
): void {
   // With detection off nothing reads the record, and it would hold every handle strongly.
   if (!available) return;
   handleInstance.set(handle, activeDB);
   wrapperInstance.set(wrapper, activeDB);
   recordHandle(activeDB, handle, wrapper);
   if (catalogAtOpen || attachingWrappers.has(wrapper)) {
      carriesCatalog.add(activeDB);
   }
   // A connect that joined an instance already dead is held, and closed so it cannot keep the instance open.
   const dead = deadInstanceOf(handle);
   if (dead) closeHolders(dead, [[handle, new WeakRef(wrapper)]]);
}

/** The shared instance `handle` was opened on, if it was bound. */
export function instanceOfHandle(
   handle: object,
): DuckDBActiveInstance | undefined {
   return handleInstance.get(handle);
}

/** Whether an INTERNAL or FATAL error has invalidated `activeDB`. */
export function isDeadDuckDBInstance(activeDB: DuckDBActiveInstance): boolean {
   return deadInstances.has(activeDB);
}

/** The dead instance `connection` was bound to, even after it closed. */
export function invalidatedInstanceOf(
   connection: object,
): DuckDBActiveInstance | undefined {
   const activeDB = wrapperInstance.get(connection);
   return activeDB && deadInstances.has(activeDB) ? activeDB : undefined;
}

/** Whether the instance `connection` is bound to is dead, even after the connection closed. */
export function isInvalidatedDuckDBConnection(connection: Connection): boolean {
   return invalidatedInstanceOf(connection) !== undefined;
}

/** Past this many abandoned instances (each a leaked pool and buffers), only a restart frees the process. */
const MAX_ABANDONED_INSTANCES = 4;

/** Dead instances kept for good because a handle on them may hold a transaction on a catalog. */
export function abandonedDuckDBInstanceCount(): number {
   let count = 0;
   for (const dead of pinned.values()) if (dead.abandoned) count++;
   return count;
}

/** Call `listener` once for each instance that dies. Returns the unsubscribe. */
export function onDuckDBInstanceDead(
   listener: (instance: DuckDBActiveInstance) => void,
): () => void {
   deathListeners.push(listener);
   return () => {
      const at = deathListeners.indexOf(listener);
      if (at >= 0) deathListeners.splice(at, 1);
   };
}

/** How a dead instance ended, once it has; at once, as "closed", for one not dead or already closed. */
export function deadInstanceClosed(
   activeDB: DuckDBActiveInstance,
): Promise<DeadInstanceOutcome> {
   return pinned.get(activeDB)?.closed ?? Promise.resolve("closed");
}

/** Forget the death state specs made, except what must outlive them: abandoned instances, and listeners (each spec unsubscribes its own). */
export function resetDuckDBDeathForTests(): void {
   deadInstances = new WeakSet();
   for (const dead of pinned.values()) {
      if (dead.abandoned) abandonedForGood.push(dead);
   }
   pinned.clear();
}

// TODO(duckdb-2.0): IsolatedSessionConnection is deleted; delete this exemption.
function isInvalidationOff(wrapper: Internals): boolean {
   let off = invalidationOff.get(wrapper);
   if (off === undefined) {
      try {
         off =
            wrapper.buildInstanceOptions().disable_database_invalidation ===
            "true";
      } catch {
         off = false;
      }
      invalidationOff.set(wrapper, off);
   }
   return off;
}

/** The error that killed each instance: the first fatal one that is not DuckDB's own invalidation answer. */
const killers = new WeakMap<DuckDBActiveInstance, unknown>();

/** Mark the instance `handle` is bound to dead, once: pin it, tell the listeners, log. Records its killer even when the instance is already dead. */
function markInstanceDead(
   wrapper: Internals,
   handle: object,
   error: Error,
): void {
   const instance = handleInstance.get(handle);
   // TODO(duckdb-2.0): duckdb#28650 leaves the instance usable after an attached catalog's error; mark only on a default-database or query-time fatal error.
   if (!instance || isInvalidationOff(wrapper)) return;
   // A sibling whose native call started after the invalidation can reach JS first with the invalidation answer, which must not take the killer's own error.
   if (
      !killers.has(instance) &&
      !DUCKDB_INVALIDATED_ERROR.test(error.message)
   ) {
      killers.set(instance, error);
   }
   if (deadInstances.has(instance)) return;
   deadInstances.add(instance);
   // The record holds real handles only (a pending connect's placeholder never enters it), retired mid-call ones included.
   const holders = [...(boundHandles.get(instance) ?? [])];
   const dead = pinDeadInstance(instance, [
      handle,
      ...holders.map(([held]) => held),
   ]);
   for (const listener of [...deathListeners]) {
      try {
         listener(instance);
      } catch (listenerError) {
         logger.warn("A DuckDB instance death listener failed", {
            instance: instanceIdOf(instance),
            errorCode: errorCodeOf(listenerError),
         });
      }
   }
   // The type only, never the message, which can quote a value.
   logger.error("A fatal DuckDB error invalidated a shared instance", {
      code: "duckdb_instance_invalidated",
      instance: duckDBInstanceId(undefined, instance.instance),
      fatalType: fatalErrorType(error),
   });
   interruptInFlight(handle, holders);
   // Last: closing runs the detach and disconnect paths, which must find the instance dead and every handle pinned.
   closeHolders(dead, holders);
}

/** Interrupt each sibling's call in flight, so a long statement on a dead instance fails now instead of holding its drain for as long as it runs. */
function interruptInFlight(
   failing: object,
   holders: Array<[object, WeakRef<object>]>,
): void {
   for (const [handle, ref] of holders) {
      const wrapper = ref.deref();
      if (handle === failing || !wrapper || !(inFlight.get(wrapper) ?? 0)) {
         continue;
      }
      try {
         (handle as NativeConnection).interrupt();
      } catch {
         // Best effort: the call then ends when it ends, as before.
      }
   }
}

/** Close every wrapper still on a dead instance, so it drains instead of waiting for each holder's release. */
function closeHolders(
   dead: DeadInstance,
   holders: Array<[object, WeakRef<object>]>,
): void {
   for (const [handle, ref] of holders) {
      const wrapper = ref.deref() as DuckDBConnection | undefined;
      if (wrapper) {
         // A failed close must never reach the failing statement's own error path.
         wrapper
            .close()
            .then(() => hardCloseWhenIdle(wrapper))
            .catch((closeError: unknown) =>
               logger.warn(
                  "Failed to close a connection on a dead DuckDB instance",
                  {
                     connection: wrapper.name,
                     instance: instanceIdOf(dead.instance),
                     errorCode: errorCodeOf(closeError),
                  },
               ),
            );
      } else {
         disconnectOrphan(dead, handle as NativeConnection);
      }
   }
}

/** A handle whose wrapper was collected has nothing in flight (a call keeps its wrapper reachable), so it goes here unless the instance must be abandoned. */
function disconnectOrphan(dead: DeadInstance, handle: NativeConnection): void {
   if (mustAbandon(dead)) return;
   try {
      handle.disconnectSync();
      forgetHandle(handle);
      // No wrapper will detach it, so db-duckdb's list would keep it.
      const listed = dead.instance.connections.indexOf(handle);
      if (listed >= 0) dead.instance.connections.splice(listed, 1);
      releaseDeadHandle(dead, handle);
   } catch (error) {
      failedDisconnects.add(handle);
      abandon(dead, "failed_disconnect");
      logger.warn("Failed to disconnect an orphaned DuckDB handle", {
         instance: instanceIdOf(dead.instance),
         errorCode: errorCodeOf(error),
      });
   }
}

/** Record that a call attaches a catalog before it runs, so an ATTACH that is itself the fatal statement still counts. */
function noteAttach(wrapper: object, transaction: TransactionEffect): void {
   if (!transaction.attaches) return;
   attachingWrappers.add(wrapper);
   const instance = wrapperInstance.get(wrapper);
   if (instance) carriesCatalog.add(instance);
}

/** The part of a Malloy-shaped text that db-duckdb streams: the last, since it runs every earlier one through `runDuckDBQuery`. */
function streamedPart(sql: string): string {
   const at = sql.lastIndexOf(DUCKDB_STATEMENT_SEPARATOR);
   return at < 0 ? sql : sql.slice(at + DUCKDB_STATEMENT_SEPARATOR.length);
}

function transactionSucceeded(
   handle: object | null,
   transaction: TransactionEffect,
): void {
   if (handle && transaction.effect !== "none") {
      mayHoldTransaction.set(handle, transaction.effect === "opens");
   }
}

/** Track the transaction state a failed call leaves, and kill the instance on a fatal error. Returns what its caller throws: the error that killed the instance when it is that one (also when it passes through a second layer), a retryable refusal for any other failure on a dead instance, else its own error. Never throws. */
function statementFailed(
   wrapper: Internals,
   handle: object | null,
   transaction: TransactionEffect,
   error: unknown,
): unknown {
   if (!handle) return error;
   try {
      const instance = handleInstance.get(handle);
      const message = error instanceof Error ? error.message : String(error);
      const fatal = error instanceof Error && DUCKDB_FATAL_ERROR.test(message);
      // A fatal error's own text proves nothing about the transaction.
      if (
         !fatal &&
         transaction.effect === "closes" &&
         NO_TRANSACTION.test(message)
      ) {
         mayHoldTransaction.set(handle, false);
      } else if (transaction.opened) {
         mayHoldTransaction.set(handle, true);
      }
      if (fatal) markInstanceDead(wrapper, handle, error);
      if (instance !== undefined && deadInstances.has(instance)) {
         return killers.get(instance) === error
            ? error
            : new DuckDBInstanceReplacingError({ cause: error });
      }
   } catch (trackingError) {
      logger.warn("Failed to record a DuckDB statement's error", {
         errorCode: errorCodeOf(trackingError),
      });
   }
   return error;
}

/** The log number of the native instance behind `active`, for a line that names it. */
function instanceIdOf(
   active: DuckDBActiveInstance | undefined,
): number | undefined {
   return active ? duckDBInstanceId(undefined, active.instance) : undefined;
}

function pinDeadInstance(
   instance: DuckDBActiveInstance,
   handles: Iterable<object>,
): DeadInstance {
   let resolveClosed!: (outcome: DeadInstanceOutcome) => void;
   const closed = new Promise<DeadInstanceOutcome>(
      (resolve) => (resolveClosed = resolve),
   );
   const dead = {
      instance,
      handles: new Set(handles),
      abandoned: false,
      closed,
      resolveClosed,
   };
   pinned.set(instance, dead);
   return dead;
}

/**
 * The dead instance `handle` is on, with `handle` among its handles: one that
 * detached before the death, or after the instance was released, joins here,
 * so its own transaction counts in the decision.
 */
function deadInstanceOf(handle: object): DeadInstance | undefined {
   const instance = handleInstance.get(handle);
   if (!instance || !deadInstances.has(instance)) return undefined;
   const dead = pinned.get(instance) ?? pinDeadInstance(instance, []);
   dead.handles.add(handle);
   return dead;
}

/** Why a dead instance is kept for good. */
type AbandonCause =
   | "catalog_transaction"
   | "failed_disconnect"
   | "failed_close";

/** Keep `dead` and its handles for good, once; the instance past the cap fails liveness. */
function abandon(dead: DeadInstance, cause: AbandonCause): void {
   if (dead.abandoned) return;
   dead.abandoned = true;
   dead.resolveClosed("abandoned");
   const instance = instanceIdOf(dead.instance);
   logger.error(
      "A DuckDB instance was abandoned; its handles are held for good",
      {
         code: "duckdb_instance_abandoned",
         instance,
         cause,
      },
   );
   if (abandonedDuckDBInstanceCount() > MAX_ABANDONED_INSTANCES) {
      markUnrecoverable("abandoned_cap", instance);
   }
}

/** Whether a handle left on a dead instance failed to disconnect, or may hold a transaction on an instance that carries a catalog; once true, it stays true. */
function mustAbandon(dead: DeadInstance): boolean {
   if (!dead.abandoned) {
      const catalog = carriesCatalog.has(dead.instance);
      const handles = [...dead.handles];
      if (handles.some((candidate) => failedDisconnects.has(candidate))) {
         abandon(dead, "failed_disconnect");
      } else if (
         catalog &&
         handles.some((candidate) => mayHoldTransaction.get(candidate) === true)
      ) {
         abandon(dead, "catalog_transaction");
      }
   }
   return dead.abandoned;
}

/** `handle` is disconnected: unpin it, and close the instance with its last one. */
function releaseDeadHandle(dead: DeadInstance, handle: object): void {
   dead.handles.delete(handle);
   closeIfDrained(dead);
}

/** Close a dead instance whose pending connect left no handle on it, which no handle release will do. */
export function releaseDeadInstanceIfIdle(
   activeDB: DuckDBActiveInstance,
): void {
   const dead = pinned.get(activeDB);
   if (dead) closeIfDrained(dead);
}

function closeIfDrained(dead: DeadInstance): void {
   if (dead.handles.size > 0 || dead.abandoned) return;
   // A connect still pending on the instance rejoins through bindDuckDBHandle, which closes it and comes back here.
   if (dead.instance.connections.length > 0) return;
   try {
      // Repeatable: db-duckdb's last detach may have closed it already.
      dead.instance.instance.closeSync();
   } catch (error) {
      // A failed close leaves native state unknown: reopening the file could open it twice.
      abandon(dead, "failed_close");
      logger.warn("Failed to close a drained DuckDB instance", {
         instance: instanceIdOf(dead.instance),
         errorCode: errorCodeOf(error),
      });
      return;
   }
   pinned.delete(dead.instance);
   dead.resolveClosed("closed");
}

async function* countedStream(
   connection: Internals,
   inner: AsyncIterableIterator<unknown>,
   sql: string,
): AsyncIterableIterator<unknown> {
   const transaction = transactionEffect(streamedPart(sql));
   noteAttach(connection, transaction);
   // Read before a sibling's death closes the wrapper and nulls it; db-duckdb's setup() opens it on the first read.
   let handle = connection.connection;
   // A death that closed the wrapper mid-call leaves its handle only in lastDetachedHandle.
   const ranOn = () =>
      handle ??
      connection.connection ??
      lastDetachedHandle.get(connection) ??
      null;
   enter(connection);
   try {
      for await (const row of inner) {
         handle ??= connection.connection;
         yield row;
      }
      transactionSucceeded(ranOn(), transaction);
   } catch (error) {
      throw statementFailed(connection, ranOn(), transaction, error);
   } finally {
      exit(connection);
   }
}

/**
 * Count native work per wrapper, and remember each wrapper's handle as it
 * detaches. Idempotent; installed once per process (connection.ts).
 */
export function installDuckDBHardClose(): void {
   if (installed) return;
   installed = true;
   if (!dbDuckDBHardCloseInternalsMatch()) {
      logger.warn(
         "DuckDB hard close is off (retired instances are freed at GC): @malloydata/db-duckdb's internals changed shape",
      );
      return;
   }
   const proto = DuckDBConnection.prototype as unknown as Internals;
   const runDuckDBQuery = proto.runDuckDBQuery;
   const runSQLStream = proto.runSQLStream;
   const detachInstance = proto.detachInstance;
   const setup = proto.setup;

   // A request already holding a wrapper when its instance dies meets the closed flag before any statement runs, so it needs the refusal here.
   proto.setup = async function (this: Internals): Promise<void> {
      if (this.closed && invalidatedInstanceOf(this)) {
         throw new DuckDBInstanceReplacingError();
      }
      return setup.call(this);
   };

   proto.runDuckDBQuery = async function (this: Internals, sql: string) {
      const transaction = transactionEffect(sql);
      noteAttach(this, transaction);
      // The handle this statement runs on: a retired wrapper's error says nothing of the instance that replaced it.
      const handle = this.connection;
      enter(this);
      try {
         const result = await runDuckDBQuery.call(this, sql);
         transactionSucceeded(handle, transaction);
         return result;
      } catch (error) {
         throw statementFailed(this, handle, transaction, error);
      } finally {
         exit(this);
      }
   };

   // Counted from the first `next()` until the stream finishes, throws or is
   // returned early; `for await` forwards `return()` to the inner stream, not `throw()`, which no caller makes.
   proto.runSQLStream = function (
      this: Internals,
      sql: string,
      options?: unknown,
   ): AsyncIterableIterator<unknown> {
      return countedStream(this, runSQLStream.call(this, sql, options), sql);
   };

   // `close()` nulls the handle right after detaching, so this is the last
   // point it can be read.
   proto.detachInstance = function (this: Internals): void {
      const handle = this.connection;
      if (handle) {
         detachedHandle.set(this, handle);
         if ((inFlight.get(this) ?? 0) > 0)
            lastDetachedHandle.set(this, handle);
         // Idle and with no transaction, it is safe to collect even if the instance dies later.
         if (
            (inFlight.get(this) ?? 0) === 0 &&
            !mayHoldTransaction.get(handle)
         ) {
            forgetHandle(handle);
         }
      }
      detachInstance.call(this);
   };
   available = true;
}

/**
 * Record that `owner` (the MalloyConfig whose lookup created it) owns
 * `connection`, so releasing the owner hard-closes it. A non-DuckDB
 * connection is ignored.
 */
export function ownDuckDBConnection(
   owner: object,
   connection: Connection,
): void {
   if (!(connection instanceof DuckDBConnection)) return;
   if (releasedOwners.has(owner)) {
      // A lookup on a generation already released (a model still holding
      // it). Nothing will release it again, so this one is freed at GC.
      logger.debug(
         "A DuckDB connection was created on a released connection generation; it is freed at GC, not hard-closed",
         { connection: connection.name },
      );
   }
   let owned = ownedBy.get(owner);
   if (!owned) {
      owned = new Set();
      ownedBy.set(owner, owned);
   }
   owned.add(connection);
}

/**
 * Forget that `owner` owns `connection`: it was closed and hard-closed on its
 * own (a DuckLake connection reopened without its catalog), so the owner's
 * release has nothing left to do for it.
 */
export function disownDuckDBConnection(
   owner: object,
   connection: Connection,
): void {
   if (!(connection instanceof DuckDBConnection)) return;
   ownedBy.get(owner)?.delete(connection);
}

/** Whether `connection` was closed (db-duckdb's own flag). */
export function isDuckDBConnectionClosed(
   connection: DuckDBConnection,
): boolean {
   return (connection as unknown as Internals).closed;
}

/**
 * Disconnect a CLOSED connection's native handle once no call on it is in
 * flight: now, or when the last one settles. Never throws; anything it cannot
 * prove safe is left to the refcount close.
 */
export function hardCloseWhenIdle(connection: DuckDBConnection): void {
   if (!available) return;
   const internals = connection as unknown as Internals;
   const handle = detachedHandle.get(connection);
   // Not closed: new work could still start on it. No handle: nothing was
   // captured (shareable mode, an open that never settled) or it is done.
   if (!internals.closed || !handle) {
      if (internals.closed) awaitingHandle.add(connection);
      // A repeat request (a second release of the same connection) keeps
      // what the first one recorded.
      if (!outcomes.has(connection)) outcomes.set(connection, "skipped");
      return;
   }
   awaitingHandle.delete(connection);
   detachedHandle.delete(connection);
   const token = {};
   const disconnect = () => {
      neverDrained.unregister(token);
      const dead = deadInstanceOf(handle);
      // TODO(duckdb-2.0): a dispose after a fatal error with a catalog transaction open is clean; delete transaction tracking, the catalog bit, the abandon set and the cap.
      if (dead && mustAbandon(dead)) {
         outcomes.set(connection, "abandoned");
         return;
      }
      try {
         handle.disconnectSync();
         outcomes.set(connection, "disconnected");
         forgetHandle(handle);
         if (dead) releaseDeadHandle(dead, handle);
      } catch (error) {
         outcomes.set(connection, "failed");
         failedDisconnects.add(handle);
         // Its native state is unknown: reopening the instance's file could open it twice.
         if (dead) abandon(dead, "failed_disconnect");
         else {
            // Back into the record (detach took it out), so a later death abandons the instance.
            const instance = handleInstance.get(handle);
            if (instance) recordHandle(instance, handle, connection);
         }
         logger.warn("Failed to disconnect a retired DuckDB connection", {
            connection: connection.name,
            instance: instanceIdOf(
               dead?.instance ?? handleInstance.get(handle),
            ),
            errorCode: errorCodeOf(error),
         });
      }
   };
   if ((inFlight.get(connection) ?? 0) === 0) {
      disconnect();
      return;
   }
   outcomes.set(connection, "deferred");
   neverDrained.register(connection, connection.name, token);
   onDrained.set(connection, disconnect);
}

/**
 * Retry a hard close that found no handle because the connection's open was
 * still in flight; called once a deferred close has detached it. A connection
 * nobody asked to hard-close is left alone.
 */
export function hardCloseIfAwaitingHandle(connection: DuckDBConnection): void {
   if (awaitingHandle.has(connection)) hardCloseWhenIdle(connection);
}

/**
 * Hard-close every DuckDB connection `owner` owns. Call it after the owner's
 * connections are closed; one still open is skipped.
 */
export function hardCloseOwnedDuckDBConnections(owner: object): void {
   const owned = ownedBy.get(owner);
   releasedOwners.add(owner);
   if (!owned) return;
   ownedBy.delete(owner);
   for (const connection of owned) hardCloseWhenIdle(connection);
}

/**
 * Close what `config` managed and the DuckDB connections it owns (a wrapped
 * lookup's own cache, which `shutdown` never reaches), then hard-close the
 * owned ones. The release path for a package's connections.
 */
export async function closeMalloyConfig(config: MalloyConfig): Promise<void> {
   try {
      const results = await Promise.allSettled([
         config.shutdown("close"),
         ...[...(ownedBy.get(config) ?? [])].map((owned) => owned.close()),
      ]);
      const failed = results.find((result) => result.status === "rejected");
      if (failed) throw failed.reason;
   } finally {
      hardCloseOwnedDuckDBConnections(config);
   }
}
