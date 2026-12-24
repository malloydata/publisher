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
 *   settles, so that handle is left to the GC; its instance's death returns it.
 *
 * Anything that cannot be proven (db-duckdb's internals changed shape, the
 * shareable mode that never detaches, a handle nobody captured) falls back to
 * the refcount close. Nothing here throws.
 *
 * An INTERNAL or FATAL error can invalidate the whole shared instance, not the
 * statement, and an instance is marked dead when DuckDB says so: its
 * invalidated text marks at once, and any other fatal text is confirmed by a
 * `SELECT 1` on a fresh native connection to the same instance, since DuckDB
 * can survive one (a catalog-side INTERNAL error). This module marks the
 * instance on the failing statement, and at the disconnect decides per
 * instance: every handle is disconnected and the instance closed, except on
 * an instance that ran any ATTACH or opened as MotherDuck, which is
 * abandoned, its handles held for good. DuckDB 1.5.5 never
 * frees one that died in a statement on a DuckLake, and disconnecting (or
 * collecting) a handle with a transaction open on a DuckLake, or on a Postgres
 * whose backend died, aborts the process. DuckDB's own storage rolls back
 * cleanly, so a plain instance is closed and its file reopens with the
 * committed rows. The death also interrupts each call in flight on the
 * instance and closes every wrapper still bound to it, so it drains at once
 * instead of waiting for each holder's release.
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
 * share-key handling in duckdb_instance_sharing.ts only: the dead-file wait
 * and refusal stay, as do this module's hard close and abandon rule.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection, MalloyConfig } from "@malloydata/malloy";
import { DuckDBInstanceReplacingError, isLoadRefusal } from "../../errors";
import {
   type DuckDBAbandonCause,
   recordDuckDBInstanceAbandon,
   recordDuckDBInstanceDeath,
   recordDuckDBReplacement,
} from "../../duckdb_instance_metrics";
import { logger } from "../../logger";
import { errorCodeOf } from "../../error_code";
import {
   DUCKDB_FATAL_ERROR,
   DUCKDB_INVALIDATED_ERROR,
   claimStepKiller,
   currentWatchedStep,
   fatalErrorType,
   isKillerMessage,
   markDuckDBKiller,
   type WatchedStep,
} from "../../duckdb_fatal";
import { duckDBInstanceId } from "./duckdb_lockdown";
import { firstDuckDBWord, tokenizeDuckDBSQL } from "./duckdb_tokens";
import { DUCKDB_STATEMENT_SEPARATOR } from "./single_select";
import { assertTestSeam } from "../../test_seam";

/** The node-api handle, as far as this module touches it. */
interface NativeConnection {
   disconnectSync(): void;
   interrupt(): void;
}

/** `@malloydata/db-duckdb`'s record of one shared instance and the handles on it. */
export type DuckDBActiveInstance = (typeof DuckDBConnection.activeDBs)[string];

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
/** What else waits for a wrapper's calls to drain, run after its disconnect. */
const afterDrained = new WeakMap<
   object,
   Array<{ run: () => void; token: object }>
>();
/** The first fatal error being confirmed on each instance: a sibling's invalidated answer that marks it meanwhile logs this type, the killer's. */
const probing = new WeakMap<DuckDBActiveInstance, Error>();
/** The watched step each probing killer's statement ran in, by killer: every prober's, since the first to be answered marks the death in its own context. */
const probingSteps = new WeakMap<
   DuckDBActiveInstance,
   Map<Error, WatchedStep>
>();
/** The handle a wrapper held when it last detached (closed or idled). */
const detachedHandle = new WeakMap<object, NativeConnection>();
/** The handle a wrapper detached with while calls were in flight, kept past its hard close until they settle, so a failing stream still names it. */
const lastDetachedHandle = new WeakMap<object, NativeConnection>();
/**
 * Releases not finished yet: {@link closeMalloyConfig} calls still running,
 * and {@link whenDuckDBCallsDrain} waiters (an instance a released wrapper
 * holds open under its running call) not run yet.
 */
let pendingDuckDBWork = 0;

/**
 * How many DuckDB releases are still under way ({@link pendingDuckDBWork}):
 * while it is above 0, an instance may still close without anything else
 * happening. 0 once every release has finished.
 */
export function pendingDuckDBReleases(): number {
   return pendingDuckDBWork;
}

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
 * reader abandoned): its handle was left to the GC after all. It also runs the
 * release a {@link whenDuckDBCallsDrain} waiter left, which must not reference
 * the connection.
 */
const neverDrained = new FinalizationRegistry<{
   name: string;
   release?: () => void;
}>(({ name, release }) => {
   // A release waiter's entry only sometimes sits beside a hard-close entry for its wrapper, so only the hard close's logs.
   if (!release) {
      logger.debug(
         "A retired DuckDB connection was collected with a call still in flight; its native database was freed by the GC, not the hard close",
         { connection: name },
      );
   }
   try {
      release?.();
   } catch (error) {
      logger.warn("A release waiting on a collected DuckDB connection failed", {
         connection: name,
         errorCode: errorCodeOf(error),
      });
   }
});

let installed = false;
let available = false;

/**
 * Where a connection's hard close stands: skipped (still open, or no handle
 * yet), deferred (waiting for its calls to drain), disconnected, abandoned (its
 * instance died carrying a catalog, or a handle on it failed to disconnect or
 * close, so the handle is kept), or failed.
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
 * was audited against. Checked once at install; a mismatch leaves every close a
 * refcount close. duckdb_statement_gate.ts relies on the same audit, assuming
 * `setup()` runs before its gate and setup statements go through
 * `runDuckDBQuery`. It never reads `activeDBs`: a release that moves it turns
 * off death detection ({@link dbDuckDBBindingFieldsMatch}) only.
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

/** Whether db-duckdb still has its static `activeDBs` instance cache. */
export function hasActiveDBs(): boolean {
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

/** A stream a wrapper is reading, which its instance's death returns. */
interface LiveStream {
   rows?: AsyncGenerator<unknown>;
   /** Set at a death that returned the stream: what its reader's next pull answers. */
   endedBy?: Error;
}

/** The streams each wrapper is reading, held while the wrapper is reachable, so a stream dropped on a live instance is still collected with its wrapper. */
const liveStreams = new WeakMap<object, Set<LiveStream>>();

/** Who hears of each native call a wrapper starts (a session pool's picks). */
const enterListeners = new WeakMap<object, Set<() => void>>();

function enter(connection: object): void {
   inFlight.set(connection, (inFlight.get(connection) ?? 0) + 1);
   const listeners = enterListeners.get(connection);
   if (listeners) for (const listener of [...listeners]) listener();
}

/**
 * Whether `owner` owns a DuckDB connection, not closed, whose native instance
 * has not opened yet ({@link ownDuckDBConnection}): a package sandbox built
 * by a lookup and still opening, so in no open-instance count.
 */
export function ownsUnopenedDuckDBConnection(owner: object): boolean {
   for (const connection of ownedBy.get(owner) ?? []) {
      if ((connection as unknown as Internals).closed) continue;
      if (instanceNow(connection) === undefined) return true;
   }
   return false;
}

/** The instance a wrapper is on now, by its share key; undefined before it opens. */
function instanceNow(connection: object): object | undefined {
   if (!hasActiveDBs()) return undefined;
   const shareKey = (connection as { shareKey?: unknown }).shareKey;
   return typeof shareKey === "string"
      ? (DuckDBConnection.activeDBs[shareKey]?.instance as object | undefined)
      : undefined;
}

/** Native calls running or queued on the connections `owner` owns ({@link ownDuckDBConnection}). */
export function ownedDuckDBCallsInFlight(owner: object): number {
   let calls = 0;
   for (const connection of ownedBy.get(owner) ?? []) {
      calls += inFlight.get(connection) ?? 0;
   }
   return calls;
}

/**
 * Native calls running or queued (waiting on the statement gate) on
 * `connection`; 0 when the count is off (db-duckdb's internals changed shape).
 */
export function duckDBCallsInFlight(connection: object): number {
   return inFlight.get(connection) ?? 0;
}

/**
 * Call `listener` synchronously each time a native call starts on
 * `connection`, before it waits on the statement gate. Returns the
 * unsubscribe. Never called when the count is off.
 */
export function onDuckDBCallStart(
   connection: object,
   listener: () => void,
): () => void {
   let listeners = enterListeners.get(connection);
   if (!listeners) {
      listeners = new Set();
      enterListeners.set(connection, listeners);
   }
   const own = listeners;
   const subscription = () => listener();
   own.add(subscription);
   return () => {
      own.delete(subscription);
   };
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
   const later = afterDrained.get(connection);
   if (later) {
      afterDrained.delete(connection);
      for (const { run, token } of later) {
         neverDrained.unregister(token);
         // One waiter that throws must not keep the rest from running.
         try {
            run();
         } catch (error) {
            logger.warn("A drained DuckDB connection's waiter failed", {
               errorCode: errorCodeOf(error),
            });
         }
      }
   }
}

/**
 * Run `run` once no call is in flight on `connection`: at once when none is
 * (and when the count is off, which reads as none), else when the last one
 * settles, after its handle's disconnect. A connection collected first, a
 * stream its reader dropped, runs it then, so `run` must not reference the
 * connection.
 */
export function whenDuckDBCallsDrain(
   connection: object,
   waiter: () => void,
): void {
   if ((inFlight.get(connection) ?? 0) === 0) {
      waiter();
      return;
   }
   // Counted until it runs, on the drain or at the wrapper's collection.
   pendingDuckDBWork++;
   let ran = false;
   const run = () => {
      if (!ran) {
         ran = true;
         pendingDuckDBWork--;
      }
      waiter();
   };
   const token = {};
   neverDrained.register(
      connection,
      { name: (connection as { name?: string }).name ?? "", release: run },
      token,
   );
   const waiting = afterDrained.get(connection) ?? [];
   waiting.push({ run, token });
   afterDrained.set(connection, waiting);
}

const ATTACHES = "attach";

/**
 * Whether any statement in `sql` attaches a catalog, read from each
 * statement's leading verb (ATTACH only ever runs as one). A single statement
 * that does not start with ATTACH (a column named "attach") is never lexed.
 */
export function attachesCatalog(sql: string): boolean {
   if (!sql.includes(";") && firstDuckDBWord(sql) !== ATTACHES) return false;
   let atStart = true;
   for (const token of tokenizeDuckDBSQL(sql)) {
      if (token.kind === "comment") continue;
      if (token.kind === "punct" && token.value === ";") {
         atStart = true;
      } else if (atStart) {
         atStart = false;
         if (token.kind === "word" && token.value === ATTACHES) return true;
      }
   }
   return false;
}

/** The shared instance each native handle was opened on. */
const handleInstance = new WeakMap<object, DuckDBActiveInstance>();
/** The instance each wrapper was last bound to; still readable once `close()` has nulled its handle. */
const wrapperInstance = new WeakMap<object, DuckDBActiveInstance>();
/** Handles whose `disconnectSync` threw: nothing will disconnect them, and their native state is unknown. */
const failedDisconnects = new WeakSet<object>();
/** Wrappers opened with database invalidation off: a fatal error fails the statement and the instance lives. */
const invalidationOff = new WeakMap<object, boolean>();
/** Wrappers that ran an ATTACH, one that did so before binding included: its instance carries the catalog once bound. */
const attachingWrappers = new WeakSet<object>();
/** Instances that ran any ATTACH, or open as a catalog (MotherDuck); never cleared, since a dead instance cannot say what it held. */
const carriesCatalog = new WeakSet<DuckDBActiveInstance>();
/** Instances a fresh connection of this module's (a death probe's, or a memory read's) failed to disconnect from: it is in no handle set, so only this record keeps their close from running with it open. */
const strandedProbes = new WeakSet<DuckDBActiveInstance>();
/** Instances a watched step's own statement killed: a failure of the connection's configuration, which its death listeners must not list as down. */
const setupKilledInstances = new WeakSet<DuckDBActiveInstance>();

/** How a dead instance ended: closed, or kept for good because it carries a catalog or its native state is unknown. */
export type DeadInstanceOutcome = "closed" | "abandoned";

/** A dead instance and the handles on it that are not yet disconnected. */
interface DeadInstance {
   instance: DuckDBActiveInstance;
   handles: Set<object>;
   abandoned: boolean;
   /** Abandoned past the cap: its connection is held down when that is at its death (a catalog instance); one abandoned later, as its handles drain, is not. */
   keptDown: boolean;
   closed: Promise<DeadInstanceOutcome>;
   resolveClosed(outcome: DeadInstanceOutcome): void;
}
let deadInstances = new WeakSet<DuckDBActiveInstance>();
/**
 * Dead instances held by strong references, with their handles, until each
 * handle disconnects and the instance closes. An abandoned instance stays here
 * for the life of the process: disconnecting or collecting a handle on a dead
 * catalog instance can abort the process, and DuckDB never frees it anyway.
 */
const pinned = new Map<DuckDBActiveInstance, DeadInstance>();
/** Abandoned instances a spec reset took out of `pinned`; never cleared, since collecting them aborts the process. */
const abandonedForGood: DeadInstance[] = [];
const deathListeners: Array<(instance: DuckDBActiveInstance) => void> = [];
/**
 * Each instance's bound handles that are not yet disconnected, with their
 * wrappers (weakly, so a record never keeps a wrapper alive). A retired handle
 * stays until its disconnect, so a death pins every handle still open on the
 * instance and its file never reopens under one.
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

/**
 * The wrappers bound to `activeDB` whose handles are not yet disconnected,
 * retired ones still draining included, and the native calls running or
 * queued on them. Undefined when the count is off (db-duckdb's internals
 * changed shape), so a reader cannot take an unknown for idle.
 */
export function duckDBInstanceUse(
   activeDB: DuckDBActiveInstance,
): { wrappers: object[]; callsInFlight: number } | undefined {
   if (!available) return undefined;
   const wrappers: object[] = [];
   let callsInFlight = 0;
   for (const ref of boundHandles.get(activeDB)?.values() ?? []) {
      const wrapper = ref.deref();
      if (!wrapper) continue;
      wrappers.push(wrapper);
      callsInFlight += inFlight.get(wrapper) ?? 0;
   }
   return { wrappers, callsInFlight };
}

/** The shared instance `wrapper` was bound to when its open settled, dead or alive, even after it closed. */
export function boundDuckDBInstanceOf(
   wrapper: object,
): DuckDBActiveInstance | undefined {
   return wrapperInstance.get(wrapper);
}

/** Whether `activeDB` ran an ATTACH or opened as a catalog (MotherDuck): a DuckLake's lost-catalog reopen counts any other holder of it. */
export function duckDBInstanceCarriesCatalog(
   activeDB: DuckDBActiveInstance,
): boolean {
   return carriesCatalog.has(activeDB);
}

/** Whether a fresh connection of this module's on `activeDB` failed to disconnect, leaving native state unknown. */
export function isStrandedDuckDBInstance(
   activeDB: DuckDBActiveInstance,
): boolean {
   return strandedProbes.has(activeDB);
}

/** Whether `activeDB` died of a statement a watched lookup step ran itself: its connection's own configuration crashes it. */
export function isSetupKilledDuckDBInstance(
   activeDB: DuckDBActiveInstance,
): boolean {
   return setupKilledInstances.has(activeDB);
}

/** Whether an INTERNAL or FATAL error has invalidated `activeDB`. */
export function isDeadDuckDBInstance(activeDB: DuckDBActiveInstance): boolean {
   return deadInstances.has(activeDB);
}

/** Whether `handle` is on a dead instance kept for good: it is never closed, so releasing a result frees nothing. */
export function isOnAbandonedDuckDBInstance(handle: object): boolean {
   const instance = handleInstance.get(handle);
   return instance !== undefined && pinned.get(instance)?.abandoned === true;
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

/**
 * The dead instances not yet closed: each one a fatal error invalidated,
 * still draining its in-flight calls or kept for good (abandoned). Out of
 * db-duckdb's cache from the moment it died, while it still holds its
 * memory until its native close.
 */
export function unclosedDeadDuckDBInstances(): DuckDBActiveInstance[] {
   return [...pinned.keys()];
}

/** Dead instances kept for good: DuckDB never frees one that died in a statement on a DuckLake it attached, and closing one in an unknown state could leave its file open twice. */
export function abandonedDuckDBInstanceCount(): number {
   let count = 0;
   for (const dead of pinned.values()) if (dead.abandoned) count++;
   return count;
}

/** Whether `activeDB` died and was abandoned past the cap; read by a death listener, it says so only for an instance abandoned at its death (one carrying a catalog). */
export function isKeptDownDuckDBInstance(
   activeDB: DuckDBActiveInstance,
): boolean {
   return pinned.get(activeDB)?.keptDown === true;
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
   assertTestSeam("resetDuckDBDeathForTests");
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

/** Claim a death for a watched step; its callback failing must not leave the instance dead but unpinned, so it is logged by code. */
function claimSetupKill(step: WatchedStep | undefined, error: Error): boolean {
   try {
      return claimStepKiller(step, error);
   } catch (watchError) {
      logger.warn("A DuckDB setup-crash watch failed", {
         errorCode: errorCodeOf(watchError),
      });
      return true;
   }
}

/** Mark the instance `handle` is bound to dead, once: pin it, tell the listeners, log. */
function markInstanceDead(
   wrapper: Internals,
   handle: object,
   error: Error,
): void {
   const instance = handleInstance.get(handle);
   if (!instance || deadInstances.has(instance) || isInvalidationOff(wrapper)) {
      return;
   }
   deadInstances.add(instance);
   // Claimed here, before the listeners, by the step this statement ran in or by the one whose killer is being probed: a sibling's invalidated answer can mark the death first.
   const claimed = [
      claimSetupKill(currentWatchedStep(), error),
      ...[...(probingSteps.get(instance) ?? [])].map(([killer, step]) =>
         claimSetupKill(step, killer),
      ),
   ];
   if (claimed.some(Boolean)) setupKilledInstances.add(instance);
   // The record holds real handles only (a pending connect's placeholder never enters it), retired mid-call ones included.
   const holders = [...(boundHandles.get(instance) ?? [])];
   const dead = pinDeadInstance(instance, [
      handle,
      ...holders.map(([held]) => held),
   ]);
   // The type only, never the message, which can quote a value.
   logger.error("A fatal DuckDB error invalidated a shared instance", {
      code: "duckdb_instance_invalidated",
      instance: duckDBInstanceId(undefined, instance.instance),
      fatalType: fatalErrorType(probing.get(instance) ?? error),
   });
   recordDuckDBInstanceDeath();
   // Decided now, before the listeners: a catalog instance is never freed, so its file is refused and, past the cap, its connection held down at once.
   if (carriesCatalog.has(instance)) abandon(dead, "catalog");
   else if (strandedProbes.has(instance)) abandon(dead, "failed_disconnect");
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
   interruptInFlight(handle, holders);
   returnStreams(holders);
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

/** Return each paused stream on a dead instance, so it runs its `finally` and drains, and refuse its reader's next pull: an end of rows would read as a complete result. */
function returnStreams(holders: Array<[object, WeakRef<object>]>): void {
   for (const [, ref] of holders) {
      const wrapper = ref.deref();
      for (const stream of [
         ...(wrapper ? (liveStreams.get(wrapper) ?? []) : []),
      ]) {
         stream.endedBy = new DuckDBInstanceReplacingError();
         // The inner iterator's return can reject on a dead instance; the reader hears of it through endedBy.
         void stream.rows?.return(undefined).catch(() => {});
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
      const listed = (dead.instance.connections as object[]).indexOf(handle);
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
function noteAttach(wrapper: object, sql: string): void {
   if (!attachesCatalog(sql)) return;
   attachingWrappers.add(wrapper);
   const instance = wrapperInstance.get(wrapper);
   if (instance) carriesCatalog.add(instance);
}

/** The part of a Malloy-shaped text that db-duckdb streams: the last, since it runs every earlier one through `runDuckDBQuery`. */
function streamedPart(sql: string): string {
   const at = sql.lastIndexOf(DUCKDB_STATEMENT_SEPARATOR);
   return at < 0 ? sql : sql.slice(at + DUCKDB_STATEMENT_SEPARATOR.length);
}

/** A native connection of `@duckdb/node-api`, as `instance.connect()` resolves it. */
export type FreshDuckDBConnection = Awaited<
   ReturnType<DuckDBActiveInstance["instance"]["connect"]>
>;

/** `SELECT 1` on a fresh native connection to `instance`: the error DuckDB answered, or undefined. Never throws, and never goes through the wrapped `runDuckDBQuery`, so its own error cannot recurse into {@link statementFailed}. */
async function probeInstance(instance: DuckDBActiveInstance): Promise<unknown> {
   // The sharing module holds an instance open while a call is in flight on a wrapper that detached from it, so this connect never races a close (which segfaults).
   const outcome = await withFreshDuckDBConnection(instance, async (fresh) => {
      await fresh.run("SELECT 1");
   });
   return "error" in outcome ? outcome.error : undefined;
}

/**
 * `work` on a fresh native connection to `instance`, opened and disconnected
 * before this returns: its value, or the error the connect or `work` threw.
 * Never throws, and never goes through the wrapped `runDuckDBQuery`. The
 * caller keeps the instance open meanwhile (a connect racing its close
 * segfaults). A connection that fails to disconnect is recorded, so the
 * instance is abandoned rather than closed under it if it dies.
 */
export async function withFreshDuckDBConnection<T>(
   instance: DuckDBActiveInstance,
   work: (fresh: FreshDuckDBConnection) => Promise<T>,
): Promise<{ value: T } | { error: unknown }> {
   let fresh: FreshDuckDBConnection;
   try {
      fresh = await instance.instance.connect();
   } catch (connectError) {
      return { error: connectError };
   }
   try {
      return { value: await work(fresh) };
   } catch (workError) {
      return { error: workError };
   } finally {
      try {
         fresh.disconnectSync();
      } catch {
         // Nothing runs on it again, but its native state is unknown: the instance is abandoned if it dies, like any failed disconnect.
         strandedProbes.add(instance);
         // A sibling's death may have pinned the instance already, with nothing left to read the record.
         const dead = pinned.get(instance);
         if (dead) {
            abandon(
               dead,
               carriesCatalog.has(instance) ? "catalog" : "failed_disconnect",
            );
         }
      }
   }
}

/** Mark the instance dead if DuckDB confirms it: a probe answering the invalidated text is proof, anything else is not and the statement's error stays its own. Decided from `deadInstances` by the caller, since a sibling can mark it meanwhile. Never throws. */
async function confirmDeath(
   wrapper: Internals,
   handle: object,
   instance: DuckDBActiveInstance,
   error: Error,
): Promise<void> {
   const fields = {
      instance: instanceIdOf(instance),
      fatalType: fatalErrorType(error),
   };
   logger.warn("A fatal DuckDB error is being confirmed with a probe", {
      code: "duckdb_fatal_probe",
      ...fields,
   });
   if (!probing.has(instance)) probing.set(instance, error);
   const step = currentWatchedStep();
   if (step) {
      let steps = probingSteps.get(instance);
      if (!steps) probingSteps.set(instance, (steps = new Map()));
      steps.set(error, step);
   }
   const answer = await probeInstance(instance);
   if (probing.get(instance) === error) probing.delete(instance);
   probingSteps.get(instance)?.delete(error);
   if (deadInstances.has(instance)) return;
   if (
      answer instanceof Error &&
      DUCKDB_INVALIDATED_ERROR.test(answer.message)
   ) {
      markInstanceDead(wrapper, handle, error);
      return;
   }
   // The code only, never a message, which can quote a value.
   logger.warn("A fatal DuckDB error did not invalidate its instance", {
      code: "duckdb_fatal_survived",
      ...fields,
      ...(answer === undefined ? {} : { probeErrorCode: errorCodeOf(answer) }),
   });
}

/** Kill the instance when DuckDB says it died. Returns what its caller throws: a fatal error that is not DuckDB's invalidation answer keeps itself (a killer when its instance died, also through a second layer), any other failure on a dead instance is a retryable refusal, else its own error. Never rejects. */
async function statementFailed(
   wrapper: Internals,
   handle: object | null,
   error: unknown,
): Promise<unknown> {
   // A statement past setup() when a sibling's death closed the wrapper (a lockdown parse awaited in between) finds no handle; a killer always has one.
   if (!handle) {
      return wrapper.closed &&
         invalidatedInstanceOf(wrapper) &&
         !isLoadRefusal(error)
         ? new DuckDBInstanceReplacingError({ cause: error })
         : error;
   }
   try {
      const instance = handleInstance.get(handle);
      const message = error instanceof Error ? error.message : String(error);
      if (error instanceof Error && DUCKDB_FATAL_ERROR.test(message)) {
         if (DUCKDB_INVALIDATED_ERROR.test(message)) {
            markInstanceDead(wrapper, handle, error);
         } else if (
            instance &&
            !deadInstances.has(instance) &&
            !isInvalidationOff(wrapper)
         ) {
            await confirmDeath(wrapper, handle, instance, error);
         }
      }
      if (instance !== undefined && deadInstances.has(instance)) {
         if (error instanceof Error && isKillerMessage(message)) {
            markDuckDBKiller(error);
            return error;
         }
         return isLoadRefusal(error)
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
export function instanceIdOf(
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
      keptDown: false,
      closed,
      resolveClosed,
   };
   pinned.set(instance, dead);
   return dead;
}

/** The dead instance `handle` is on, with `handle` among its handles: one bound after the death joins here. */
function deadInstanceOf(handle: object): DeadInstance | undefined {
   const instance = handleInstance.get(handle);
   if (!instance || !deadInstances.has(instance)) return undefined;
   const dead = pinned.get(instance) ?? pinDeadInstance(instance, []);
   dead.handles.add(handle);
   return dead;
}

/** Keep `dead` and its handles for good, once; past the cap its connection is held down (duckdb_instance_sharing.ts lists it). */
function abandon(dead: DeadInstance, cause: DuckDBAbandonCause): void {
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
   recordDuckDBInstanceAbandon(cause);
   if (abandonedDuckDBInstanceCount() > MAX_ABANDONED_INSTANCES) {
      dead.keptDown = true;
   }
}

/** Whether a handle or a death probe's connection on a dead instance failed to disconnect, or the instance carries a catalog; once true, it stays true. */
function mustAbandon(dead: DeadInstance): boolean {
   if (!dead.abandoned) {
      if (carriesCatalog.has(dead.instance)) {
         // DuckDB 1.5.5 never frees an instance whose dying statement read a DuckLake, BEGIN or not, and no text says which statement read which catalog.
         abandon(dead, "catalog");
      } else if (
         strandedProbes.has(dead.instance) ||
         [...dead.handles].some((handle) => failedDisconnects.has(handle))
      ) {
         abandon(dead, "failed_disconnect");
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
   if (dead.handles.size > 0 || mustAbandon(dead)) return;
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
   stream: LiveStream,
): AsyncGenerator<unknown> {
   noteAttach(connection, streamedPart(sql));
   // Read before a sibling's death closes the wrapper and nulls it; db-duckdb's setup() opens it on the first read.
   let handle = connection.connection;
   // A death that closed the wrapper mid-call leaves its handle only in lastDetachedHandle.
   const ranOn = () =>
      handle ??
      connection.connection ??
      lastDetachedHandle.get(connection) ??
      null;
   enter(connection);
   // Registered once started: a stream never pulled has no call in flight and nothing to return.
   const live = liveStreams.get(connection) ?? new Set<LiveStream>();
   liveStreams.set(connection, live);
   live.add(stream);
   try {
      for await (const row of inner) {
         handle ??= connection.connection;
         yield row;
      }
   } catch (error) {
      throw await statementFailed(connection, ranOn(), error);
   } finally {
      live.delete(stream);
      exit(connection);
   }
}

/** What `runSQLStream` hands its reader: a pull once the stream was returned by a death is refused, since the generator's own end would read as a complete result. A pull already in flight keeps its own row or error, but its end of rows is refused too. */
function guardStream(
   rows: AsyncGenerator<unknown>,
   stream: LiveStream,
): AsyncIterableIterator<unknown> {
   stream.rows = rows;
   return {
      [Symbol.asyncIterator]() {
         return this;
      },
      async next(...args: [] | [undefined]) {
         if (stream.endedBy) throw stream.endedBy;
         const result = await rows.next(...args);
         if (result.done && stream.endedBy) throw stream.endedBy;
         return result;
      },
      return: (value?: unknown) => rows.return(value),
      throw: (error?: unknown) => rows.throw(error),
   };
}

/**
 * Count native work per wrapper, and remember each wrapper's handle as it
 * detaches. Idempotent; installed once per process (connection.ts).
 */
export function installDuckDBHardClose(): void {
   if (installed) return;
   installed = true;
   if (!dbDuckDBConnectionMembersMatch()) {
      logger.warn(
         "DuckDB hard close and fatal-error recovery are off (retired instances are freed at GC, and a connection whose instance a fatal error invalidates fails until a restart): @malloydata/db-duckdb's internals changed shape",
      );
      return;
   }
   const proto = DuckDBConnection.prototype as unknown as Internals;
   const runDuckDBQuery = proto.runDuckDBQuery;
   const runSQLStream = proto.runSQLStream;
   const detachInstance = proto.detachInstance;
   const setup = proto.setup;

   // A wrapper closed by its instance's death, or by a release before it, meets the closed flag before any statement runs: the refusal, not "is closed", since a retry reaches a fresh instance.
   proto.setup = async function (this: Internals): Promise<void> {
      if (this.closed && invalidatedInstanceOf(this)) {
         throw new DuckDBInstanceReplacingError();
      }
      return setup.call(this);
   };

   proto.runDuckDBQuery = async function (this: Internals, sql: string) {
      noteAttach(this, sql);
      // The handle this statement runs on: a retired wrapper's error says nothing of the instance that replaced it.
      const handle = this.connection;
      enter(this);
      try {
         return await runDuckDBQuery.call(this, sql);
      } catch (error) {
         throw await statementFailed(this, handle, error);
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
      const stream: LiveStream = {};
      return guardStream(
         countedStream(
            this,
            runSQLStream.call(this, sql, options),
            sql,
            stream,
         ),
         stream,
      );
   };

   // `close()` nulls the handle right after detaching, so this is the last
   // point it can be read.
   proto.detachInstance = function (this: Internals): void {
      const handle = this.connection;
      if (handle) {
         detachedHandle.set(this, handle);
         if ((inFlight.get(this) ?? 0) > 0)
            lastDetachedHandle.set(this, handle);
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

/** Why a lookup evicts a wrapper: its locked instance lost the catalog, died, or refused its open while the dead instance drained. */
export type DuckDBEviction = "catalog_missing" | "invalidated" | "draining";

/**
 * Retire a wrapper an eviction replaces: log why (a lost DuckLake catalog is
 * logged by its caller, a pool member's retirement is not logged), disown it
 * from `owner`, close it, and hard-close it once idle. Never rejects.
 */
export function retireEvictedDuckDBConnection(
   owner: object,
   connection: DuckDBConnection,
   logged: {
      connection: string;
      origin: string;
      reason: DuckDBEviction | "pool_member";
      instance?: number;
   },
   close: () => Promise<void> = () => connection.close(),
): Promise<void> {
   if (logged.reason === "invalidated" || logged.reason === "draining") {
      logger.info(
         "Replacing a DuckDB connection whose instance died, or whose open was refused while the dead instance drained",
         logged,
      );
      recordDuckDBReplacement();
   }
   disownDuckDBConnection(owner, connection);
   return close()
      .then(() => hardCloseWhenIdle(connection))
      .catch((error: unknown) => {
         logger.warn("Failed to close an evicted DuckDB connection", {
            ...logged,
            errorCode: errorCodeOf(error),
         });
      });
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
      // TODO(duckdb-2.0): a dispose after a fatal error with a catalog transaction open is clean; once a close after a death in a catalog statement also frees the instance (1.5.5 never does), delete the catalog bit, the abandon set and the cap.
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
         // Still in the record, so a later death abandons the instance.
         if (dead) abandon(dead, "failed_disconnect");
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
   neverDrained.register(connection, { name: connection.name }, token);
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
   pendingDuckDBWork++;
   try {
      const results = await Promise.allSettled([
         config.shutdown("close"),
         ...[...(ownedBy.get(config) ?? [])].map((owned) => owned.close()),
      ]);
      const failed = results.find((result) => result.status === "rejected");
      if (failed) throw failed.reason;
   } finally {
      pendingDuckDBWork--;
      hardCloseOwnedDuckDBConnections(config);
   }
}
