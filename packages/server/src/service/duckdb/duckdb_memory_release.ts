// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Give memory back: DuckDB's allocator flushed while queries run and once they
 * stop ({@link startPeriodicDuckDBFlush}), and more under pressure, before the
 * memory governor's refusals have to hold for long (package_memory_governor.ts
 * calls {@link releaseDuckDBMemory}).
 *
 * DuckDB keeps what it has read and built up to each instance's
 * `memory_limit`, and on Linux its bundled jemalloc keeps what DuckDB frees
 * until something flushes it. An idle instance gives nothing back on its own.
 * Before DuckDB's own, a pass stops the package-load workers that have no job:
 * the loads they are kept for are refused while it runs, each holds a JS heap
 * that its idle thread seldom collects, and the next load starts one again.
 * Then three releases, cheapest first:
 *
 * 1. **Flush the allocator**, every pass. Changing `memory_limit` on any
 *    DuckDB instance ends in DuckDB's `Allocator::FlushAll`, which purges
 *    every jemalloc arena in the process, whichever instance freed the
 *    memory. A private one-thread instance this module owns (the janitor)
 *    sets its own limit to the value it already has, so the flush reaches the
 *    memory every locked instance freed. Measured with the 0.23.0 image on
 *    Linux, six instances idle after their work: 1570 MiB of anonymous memory
 *    to 1083 MiB, and the same with the six locked. It touches no instance's
 *    state, so it runs whatever is in flight.
 * 2. **Squeeze idle unlocked instances**: lower an instance's `memory_limit`
 *    to {@link SQUEEZE_MEMORY_LIMIT} and restore it, which evicts what DuckDB
 *    holds (its caches, and its in-memory tables to its spill directory).
 *    Measured on the same six, unlocked: 1083 MiB to 166 MiB. Only an
 *    instance with no statement in flight or queued on any of its
 *    connections, and through a native connection of its own, so no
 *    caller's session runs it; every session's statement gate is held from
 *    before the limit is lowered (its eviction can take seconds) until it is
 *    restored, so none runs a statement under the squeezed limit. DuckDB refuses `SET` on an instance whose
 *    configuration is locked (`lock_configuration`), internal statement or
 *    not, and every package sandbox and environment connection is locked: so
 *    in practice this reaches the instances a build or an admin load opens
 *    for itself, and the rest are released only by step 3.
 * 3. **Unload least recently used versions**, under sustained pressure only:
 *    one loaded package version per pass, never its package's `latest`, never
 *    one served within {@link UNLOAD_IDLE_MS}, with a DuckDB call in flight on
 *    its sandbox, or whose package has a build writing in this process. Its
 *    connections close after the usual drain, freeing its sandbox, and the
 *    next request for it loads it again, once the governor admits loads.
 */

import { AsyncResource } from "node:async_hooks";
import {
   DuckDBInstance,
   type DuckDBConnection as NativeConnection,
} from "@duckdb/node-api";
import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import { lazyCounter } from "../../telemetry";
import {
   type DuckDBActiveInstance,
   duckDBInstanceCarriesCatalog,
   duckDBInstanceUse,
   instanceIdOf,
   isDeadDuckDBInstance,
   isStrandedDuckDBInstance,
   onDuckDBActivity,
   withFreshDuckDBConnection,
} from "./duckdb_hard_close";
import {
   holdDuckDBInstanceOpen,
   openDuckDBInstances,
} from "./duckdb_instance_sharing";
import {
   isNativeInstanceLocked,
   openTimeLockdownOptions,
   runExclusiveOnNativeInstance,
} from "./duckdb_lockdown";
import { registerHeldDuckDBInstance } from "./duckdb_instance_caps";
import { withStatementGatesIfFree } from "./duckdb_statement_gate";
import { escapeSQL, runSQLRows } from "./duckdb_session_setup";
import { assertTestSeam } from "../../test_seam";

/** The `memory_limit` an idle instance is squeezed to, before its own is restored. */
const SQUEEZE_MEMORY_LIMIT = "32MB";

/** How long a version must go unserved before memory pressure may unload it. */
export const UNLOAD_IDLE_MS = 5 * 60_000;

/** The janitor's own `memory_limit`: it holds nothing. */
const JANITOR_MEMORY_LIMIT = "32MB";

/** Label: action ('periodic_flush'|'flush'|'squeeze'|'unload'). */
const releases = lazyCounter(
   "publisher_memory_releases_total",
   "Memory releases. Label: action ('periodic_flush': the process's DuckDB allocator flushed while queries run and once after, governor or not. The rest the memory governor makes under pressure: 'flush': the same allocator flushed, once a pass; 'squeeze': an idle unlocked DuckDB instance's memory_limit lowered and restored; 'unload': a least recently used package version unloaded).",
);

/** DuckDB's own accounting before and after a squeeze; `partial` when it could not reach its target. */
interface SqueezeResult {
   beforeBytes: number;
   afterBytes: number;
   partial?: boolean;
}

/** One DuckDB instance a squeeze may reach. */
export interface SqueezeTarget {
   /** The instance's number in logs. */
   id: number | undefined;
   /** Its configuration is locked: no `SET` reaches it. */
   locked(): boolean;
   /** A statement is in flight or queued on one of its connections. */
   busy(): boolean;
   /** Lower and restore its limit; DuckDB's own accounting before and after. */
   squeeze(): Promise<SqueezeResult>;
}

interface SqueezeOutcome {
   squeezed: number;
   /** Of those squeezed, the ones DuckDB could not bring down to the target. */
   partial: number;
   skippedBusy: number;
   skippedLocked: number;
   failed: number;
   /** What DuckDB's own accounting (`duckdb_memory()`) dropped by, summed. */
   freedBytes: number;
}

/** Whether `error` is DuckDB refusing a `SET` on a locked configuration. */
export function isLockedConfigurationError(error: unknown): boolean {
   return (
      error instanceof Error &&
      /the configuration has been locked/i.test(error.message)
   );
}

/**
 * Squeeze each target that is unlocked and idle, one at a time; skip the
 * rest. Busy is read right before each squeeze, never cached. Never throws.
 */
export async function squeezeIdleInstances(
   targets: Iterable<SqueezeTarget>,
   { limit = Infinity }: { limit?: number } = {},
): Promise<SqueezeOutcome & { lastAttempted?: number }> {
   const outcome: SqueezeOutcome & { lastAttempted?: number } = {
      squeezed: 0,
      partial: 0,
      skippedBusy: 0,
      skippedLocked: 0,
      failed: 0,
      freedBytes: 0,
   };
   let attempts = 0;
   for (const target of targets) {
      // Only a squeeze costs work; a skip is a read of two flags.
      if (attempts >= limit) break;
      if (target.locked()) {
         outcome.skippedLocked++;
         continue;
      }
      if (target.busy()) {
         outcome.skippedBusy++;
         continue;
      }
      attempts++;
      outcome.lastAttempted = target.id;
      try {
         const { beforeBytes, afterBytes, partial } = await target.squeeze();
         outcome.squeezed++;
         if (partial) outcome.partial++;
         outcome.freedBytes += Math.max(0, beforeBytes - afterBytes);
      } catch (error) {
         if (isLockedConfigurationError(error)) {
            outcome.skippedLocked++;
         } else if (error instanceof InstanceBecameBusyError) {
            outcome.skippedBusy++;
         } else {
            outcome.failed++;
            logger.warn("Could not squeeze an idle DuckDB instance's memory", {
               instance: target.id,
               errorCode: errorCodeOf(error),
            });
         }
      }
   }
   return outcome;
}

/** A statement started on the instance while its squeeze was being set up. */
class InstanceBecameBusyError extends Error {}

async function usedBytes(connection: NativeConnection): Promise<number> {
   const rows = runSQLRows(
      (
         await connection.runAndReadAll(
            "SELECT coalesce(sum(memory_usage_bytes), 0)::BIGINT AS used FROM duckdb_memory()",
         )
      ).getRowObjects(),
   );
   return Number(rows[0]?.used ?? 0);
}

/** The limit text each instance's last squeeze restored, and how DuckDB read it back. */
const restoredLimits = new WeakMap<
   object,
   { restored: string; readsAs: string }
>();

/**
 * Lower `instance`'s `memory_limit` to {@link SQUEEZE_MEMORY_LIMIT} and put
 * back the one it had, on a native connection of its own that is closed
 * after. `busy` is read again once that connection is open, right before the
 * `SET`. A limit DuckDB cannot reach (blocks pinned by a statement) still
 * evicts what it can, and the old limit is restored either way.
 *
 * Lowering the limit evicts and spills before the `SET` returns, which can
 * take seconds. Called bare, as on a raw node-api instance, nothing holds the
 * instance's own sessions back meanwhile. {@link openSqueezeTargets}' squeeze
 * holds every wrapper's statement gate across it (squeezeHoldingGates), so
 * none of them runs a statement under the squeezed limit.
 */
export async function squeezeNativeInstance(
   instance: DuckDBInstance,
   busy: () => boolean,
): Promise<SqueezeResult> {
   const connection = await instance.connect();
   try {
      return await squeezeOn(connection, instance, busy);
   } finally {
      connection.disconnectSync();
   }
}

/** {@link squeezeNativeInstance}'s statements, on `connection`, a fresh native connection to the instance `key` names. */
async function squeezeOn(
   connection: NativeConnection,
   key: object,
   busy: () => boolean,
): Promise<SqueezeResult> {
   const [settings] = runSQLRows(
      (
         await connection.runAndReadAll(
            "SELECT current_setting('memory_limit') AS memory_limit, current_setting('lock_configuration') AS locked",
         )
      ).getRowObjects(),
   );
   // A lock Publisher did not record (Malloy's, as a sandbox opens).
   if (settings?.locked === true || settings?.locked === "true") {
      throw new Error("Skipped: the configuration has been locked");
   }
   const read = String(settings?.memory_limit ?? "");
   if (read === "") throw new Error("memory_limit could not be read");
   // DuckDB renders a limit rounded (`953.6 MiB`) and reads that back a
   // little lower, so restoring each pass's reading would shrink the limit
   // pass by pass. The text this module restored last is reused while the
   // instance still reads as it left it; a different reading is a limit
   // something else set since, and is taken as the one to restore.
   const last = restoredLimits.get(key);
   const limit = last && last.readsAs === read ? last.restored : read;
   const beforeBytes = await usedBytes(connection);
   if (busy()) throw new InstanceBecameBusyError();
   let partial = false;
   try {
      await connection.run(
         `SET GLOBAL memory_limit = '${escapeSQL(SQUEEZE_MEMORY_LIMIT)}'`,
      );
   } catch (error) {
      // A locked configuration refuses this and the restore alike.
      if (isLockedConfigurationError(error)) throw error;
      // Otherwise DuckDB could not evict down to the target (blocks still
      // pinned): it evicted what it could and kept the old limit. Restored
      // below as any squeeze is, and reported as partial.
      partial = true;
      logger.info("A DuckDB instance could not be squeezed to its target", {
         errorCode: errorCodeOf(error),
      });
   }
   await connection.run(`SET GLOBAL memory_limit = '${escapeSQL(limit)}'`);
   const [restoredAs] = runSQLRows(
      (
         await connection.runAndReadAll(
            "SELECT current_setting('memory_limit') AS memory_limit",
         )
      ).getRowObjects(),
   );
   restoredLimits.set(key, {
      restored: limit,
      readsAs: String(restoredAs?.memory_limit ?? ""),
   });
   return { beforeBytes, afterBytes: await usedBytes(connection), partial };
}

/** Who holds an instance open while it is squeezed (holdDuckDBInstanceOpen). */
const SQUEEZER = {};

/**
 * The open db-duckdb instances of this thread, each once, as squeeze targets.
 * As the memory reader does (duckdb_instance_memory.ts): an instance that is
 * dead, stranded, carries a catalog (DuckLake, MotherDuck: it is not touched
 * outside its own sessions), or is closing is left out; one still opening (no
 * bound wrapper yet) or with a call running or queued on any of its wrappers,
 * a retired one draining included, is busy. The squeeze holds the instance
 * open on a fresh native connection, as that reader does, so it never races
 * the instance's close.
 */
export function openSqueezeTargets(): SqueezeTarget[] {
   return openDuckDBInstances()
      .map(({ activeDB }) => activeDB)
      .filter(
         (activeDB) =>
            !isDeadDuckDBInstance(activeDB) &&
            !isStrandedDuckDBInstance(activeDB) &&
            !duckDBInstanceCarriesCatalog(activeDB) &&
            activeDB.connections.length > 0,
      )
      .map((activeDB) => {
         const busy = () => {
            const use = duckDBInstanceUse(activeDB);
            // Unknown (the count is off) is never read as idle.
            return (
               use === undefined ||
               use.callsInFlight > 0 ||
               use.wrappers.length === 0
            );
         };
         return {
            id: instanceIdOf(activeDB),
            locked: () =>
               isNativeInstanceLocked(activeDB.instance) ||
               opensLocked(activeDB),
            busy,
            squeeze: () => squeezeActiveInstance(activeDB, busy),
         };
      });
}

/**
 * Whether a connection on `activeDB` is one Malloy locks as it opens (a
 * package sandbox, an environment connection with setupSQL): its lock lands
 * in its own setup, outside the exclusive lane, so a squeeze could straddle
 * it and leave the instance at the squeezed limit. Never squeezed.
 */
function opensLocked(activeDB: DuckDBActiveInstance): boolean {
   for (const wrapper of duckDBInstanceUse(activeDB)?.wrappers ?? []) {
      const normalized = (
         wrapper as {
            normalized?: {
               lockConfiguration?: unknown;
               securityPolicy?: unknown;
            };
         }
      ).normalized;
      if (
         normalized?.lockConfiguration === true ||
         (normalized?.securityPolicy ?? "none") !== "none"
      ) {
         return true;
      }
   }
   return false;
}

/**
 * The squeeze on a fresh native connection, holding the statement gate of
 * every wrapper on the instance: lowering the limit evicts and spills, which
 * can take seconds, and a statement one of the instance's own sessions
 * started meanwhile would run under the squeezed limit and could fail. With
 * the gates held, such a statement waits for the restore. An instance with a
 * gate taken (a statement queued or running, a stream being read) is busy
 * and skipped; one whose gates are not installed is never squeezed. The
 * sessions are the ones on the instance when the squeeze starts: one that
 * joins it during the squeeze holds no gate the squeeze took. The instances a
 * squeeze reaches (a build's, an admin load's) are each a session of their
 * own, joined by none; a storage destination's pool, which does take new
 * sessions, is locked and never squeezed.
 */
async function squeezeHoldingGates(
   activeDB: DuckDBActiveInstance,
   busy: () => boolean,
): Promise<{ value: SqueezeResult } | { error: unknown }> {
   const wrappers = duckDBInstanceUse(activeDB)?.wrappers ?? [];
   if (wrappers.length === 0) return { error: new InstanceBecameBusyError() };
   const held = await withStatementGatesIfFree(wrappers, () =>
      withFreshDuckDBConnection(activeDB, (fresh) =>
         squeezeOn(fresh, activeDB.instance, busy),
      ),
   );
   return held.ran ? held.value : { error: new InstanceBecameBusyError() };
}

/**
 * Squeeze `activeDB` held open, on a fresh native connection, in the
 * instance's exclusive lane: a lockdown (duckdb_lockdown.ts) waits for the
 * squeeze to restore the limit, and the squeeze, once it runs, finds the
 * lock and leaves the instance alone. The catalog flag is read again in the
 * lane, since an attach may have landed since the targets were listed.
 */
async function squeezeActiveInstance(
   activeDB: DuckDBActiveInstance,
   busy: () => boolean,
): Promise<SqueezeResult> {
   const release = holdDuckDBInstanceOpen(activeDB, SQUEEZER);
   // Closing: nothing is left to squeeze.
   if (!release) throw new InstanceBecameBusyError();
   let outcome: { value: SqueezeResult } | { error: unknown };
   try {
      outcome = await runExclusiveOnNativeInstance(activeDB.instance, () =>
         duckDBInstanceCarriesCatalog(activeDB) || opensLocked(activeDB)
            ? Promise.resolve({
                 error: new Error("Skipped: the configuration has been locked"),
              })
            : squeezeHoldingGates(activeDB, busy),
      );
   } finally {
      // A fresh connection that failed to disconnect keeps the instance open,
      // as the memory reader leaves it: closing it could free what it uses.
      if (!isStrandedDuckDBInstance(activeDB)) release();
   }
   if ("error" in outcome) throw outcome.error;
   return outcome.value;
}

/** What the janitor flushes through: a connection that runs one statement. */
interface JanitorConnection {
   run(sql: string): Promise<unknown>;
}

/** The janitor: a private one-thread in-memory instance, its connection kept open. */
async function openJanitor(): Promise<JanitorConnection> {
   // Publisher's own constant statements only, and no data: no file or
   // network access, no persistent secrets, one thread of each kind (DuckDB
   // 2.0 starts 4 async threads per CPU at create unless told otherwise). The
   // instance is held by its connection for the process's life.
   const instance = await DuckDBInstance.create(":memory:", {
      threads: "1",
      async_threads: "1",
      memory_limit: JANITOR_MEMORY_LIMIT,
      enable_external_access: "false",
      autoinstall_known_extensions: "false",
      autoload_known_extensions: "false",
      ...openTimeLockdownOptions(true),
   });
   let connection: NativeConnection;
   try {
      connection = await instance.connect();
   } catch (error) {
      // Not held: the next flush opens another, and this one must not stay.
      instance.closeSync();
      throw error;
   }
   registerHeldDuckDBInstance(instance, JANITOR_MEMORY_LIMIT);
   return { run: (sql) => connection.run(sql) };
}

/**
 * A flush of the process's allocator over the janitor `open` returns,
 * opened on the first flush and reused after (opened again only after an
 * open that failed). Each flush sets the janitor's `memory_limit` to the
 * value it has, which ends in DuckDB's `Allocator::FlushAll`, purging every
 * jemalloc arena in the process; a no-op where DuckDB uses the system
 * allocator (macOS, Windows). One runs at a time: a caller that comes while
 * one runs gets that one.
 */
export function allocatorFlusher(
   open: () => Promise<JanitorConnection>,
): () => Promise<void> {
   let janitor: Promise<JanitorConnection> | undefined;
   let running: Promise<void> | undefined;
   const flush = async (): Promise<void> => {
      janitor ??= open();
      let connection: JanitorConnection;
      try {
         connection = await janitor;
      } catch (error) {
         janitor = undefined;
         throw error;
      }
      await connection.run(
         `SET memory_limit = '${escapeSQL(JANITOR_MEMORY_LIMIT)}'`,
      );
   };
   return () =>
      (running ??= flush().finally(() => {
         running = undefined;
      }));
}

/** The real janitor opener, for specs that stub the native instance. */
export function openJanitorForTesting(): Promise<JanitorConnection> {
   assertTestSeam("openJanitorForTesting");
   return openJanitor();
}

/** Flush the process's allocator through the janitor ({@link allocatorFlusher}). */
export const flushDuckDBAllocator = allocatorFlusher(openJanitor);

/** While DuckDB queries run, the allocator is flushed at most this often. */
export const DUCKDB_FLUSH_INTERVAL_MS = 5_000;

/** What the periodic flush runs on; injectable for tests. */
interface PeriodicFlushDeps {
   flush(): Promise<void>;
   onActivity(listener: () => void): () => void;
   setTimer(run: () => void, ms: number): { unref(): void; cancel(): void };
}

/**
 * Flush DuckDB's allocator every {@link DUCKDB_FLUSH_INTERVAL_MS} while
 * queries run, and once more a whole interval after the last. DuckDB 2.0's
 * idle workers no longer give back what others freed, as 1.5's did: idle after
 * a burst on Linux, the server held 864 to 1166 MiB without this and 732 to
 * 739 with it, at the same speed (docs/performance.md).
 *
 * The last flush waits, since DuckDB's workers hand over their own caches only
 * after half a second idle: one right behind the last query leaves about 50
 * MiB. So each query owes two, the next and the one after it. With none owed
 * there is no timer and no native call. Nothing waits for a flush, which runs
 * on a native worker through an instance of its own; a failed one is
 * logged once, and the next tries again. Returns the stop.
 */
export function startPeriodicDuckDBFlush(
   deps: PeriodicFlushDeps = {
      flush: flushDuckDBAllocator,
      onActivity: onDuckDBActivity,
      setTimer: (run, ms) => {
         const timer = setTimeout(run, ms);
         return {
            unref: () => void timer.unref(),
            cancel: () => clearTimeout(timer),
         };
      },
   },
): () => void {
   // Timers are set in this context, not in that of the query that called, so
   // they keep nothing of a request alive and hold none of its locks.
   const context = new AsyncResource("DuckDBPeriodicFlush");
   let owed = 0;
   let timer: { cancel(): void } | undefined;
   let flushing = false;
   let stopped = false;
   let failing = false;
   const arm = (): void => {
      if (stopped || flushing || timer || owed === 0) return;
      const set = context.runInAsyncScope(() =>
         deps.setTimer(() => void run(), DUCKDB_FLUSH_INTERVAL_MS),
      );
      set.unref();
      timer = set;
   };
   const run = async (): Promise<void> => {
      timer = undefined;
      owed--;
      flushing = true;
      try {
         await deps.flush();
         releases().add(1, { action: "periodic_flush" });
         failing = false;
      } catch (error) {
         if (!failing) {
            logger.warn("Could not flush DuckDB's allocator", {
               errorCode: errorCodeOf(error),
            });
         }
         failing = true;
      }
      flushing = false;
      arm();
   };
   const unsubscribe = deps.onActivity(() => {
      owed = 2;
      arm();
   });
   return () => {
      stopped = true;
      unsubscribe();
      timer?.cancel();
      timer = undefined;
   };
}

/** A loaded version memory pressure might unload. */
export interface UnloadCandidate {
   environmentName: string;
   packageName: string;
   versionId: string;
   lastUsedAt: number;
   /** It may be its package's `latest` (or that is not known here). */
   mayBeLatest: boolean;
   /** In-flight work holds it: a DuckDB call on its sandbox, or a build of its package. */
   pinned: boolean;
}

/**
 * The version to unload, if any: the least recently used one that is not
 * possibly `latest`, not pinned, and unserved for at least `idleMs`. Pure.
 */
export function pickVersionToUnload(
   candidates: readonly UnloadCandidate[],
   now: number,
   idleMs: number = UNLOAD_IDLE_MS,
): UnloadCandidate | undefined {
   return [...candidates]
      .filter(
         (c) => !c.mayBeLatest && !c.pinned && now - c.lastUsedAt >= idleMs,
      )
      .sort((a, b) => a.lastUsedAt - b.lastUsedAt)[0];
}

/** At most this many instances are squeezed in one pass; the next pass goes on from there. */
export const SQUEEZES_PER_PASS = 8;

/** The instance id the last pass squeezed last: the next pass starts after it. */
let squeezeCursor: number | undefined;

/**
 * `targets` in instance-id order, starting after `cursor` and wrapping, so a
 * pass bounded by {@link SQUEEZES_PER_PASS} reaches every instance over
 * successive passes. Pure.
 */
export function rotatedPast(
   targets: Iterable<SqueezeTarget>,
   cursor: number | undefined,
): SqueezeTarget[] {
   const sorted = [...targets].sort((a, b) => (a.id ?? 0) - (b.id ?? 0));
   if (cursor === undefined) return sorted;
   const at = sorted.findIndex((t) => (t.id ?? 0) > cursor);
   return at <= 0 ? sorted : [...sorted.slice(at), ...sorted.slice(0, at)];
}

/** What one release pass did. */
interface MemoryReleaseOutcome {
   stoppedLoadWorkers: number;
   flushed: boolean;
   squeeze: SqueezeOutcome;
   unloaded?: Pick<
      UnloadCandidate,
      "environmentName" | "packageName" | "versionId"
   >;
}

/** What a release pass reaches; injectable for tests. */
export interface MemoryReleaseDeps {
   /** Stops the package-load workers with no job; answers how many, once they are gone. */
   stopIdleLoadWorkers(): Promise<number>;
   flush(): Promise<void>;
   squeezeTargets(): Iterable<SqueezeTarget>;
   /** The loaded versions, with what pins them. */
   unloadCandidates(): UnloadCandidate[];
   unload(candidate: UnloadCandidate): void;
   now(): number;
}

/**
 * One release pass: stop the idle package-load workers, flush, squeeze the idle unlocked instances, and, when
 * `unload()` answers true after those (pressure still sustained, sampled
 * afresh), unload one least recently used version.
 * Counts each release, logs what was released, and never throws.
 */
export async function releaseDuckDBMemory(
   deps: MemoryReleaseDeps,
   { unload }: { unload: () => boolean },
): Promise<MemoryReleaseOutcome> {
   let stoppedLoadWorkers = 0;
   try {
      stoppedLoadWorkers = await deps.stopIdleLoadWorkers();
   } catch (error) {
      logger.warn("Could not stop the idle package-load workers", {
         errorCode: errorCodeOf(error),
      });
   }
   let flushed = false;
   try {
      await deps.flush();
      flushed = true;
      releases().add(1, { action: "flush" });
   } catch (error) {
      logger.warn("Could not flush DuckDB's allocator", {
         errorCode: errorCodeOf(error),
      });
   }
   let targets: Iterable<SqueezeTarget> = [];
   try {
      targets = deps.squeezeTargets();
   } catch (error) {
      // The instance cache was not where it is expected: nothing to squeeze.
      logger.warn("Could not list DuckDB instances to squeeze", {
         errorCode: errorCodeOf(error),
      });
   }
   const squeeze = await squeezeIdleInstances(
      rotatedPast(targets, squeezeCursor),
      { limit: SQUEEZES_PER_PASS },
   );
   if (squeeze.lastAttempted !== undefined) {
      squeezeCursor = squeeze.lastAttempted;
   }
   if (squeeze.squeezed > 0) {
      releases().add(squeeze.squeezed, { action: "squeeze" });
   }
   const outcome: MemoryReleaseOutcome = {
      stoppedLoadWorkers,
      flushed,
      squeeze,
   };
   let mayUnload = false;
   try {
      mayUnload = unload();
   } catch (error) {
      // An unreadable answer unloads nothing.
      logger.warn("Could not decide whether to unload under memory pressure", {
         errorCode: errorCodeOf(error),
      });
   }
   if (mayUnload) {
      try {
         const pick = pickVersionToUnload(deps.unloadCandidates(), deps.now());
         if (pick) {
            deps.unload(pick);
            releases().add(1, { action: "unload" });
            outcome.unloaded = {
               environmentName: pick.environmentName,
               packageName: pick.packageName,
               versionId: pick.versionId,
            };
         }
      } catch (error) {
         logger.warn(
            "Could not unload a package version under memory pressure",
            {
               errorCode: errorCodeOf(error),
            },
         );
      }
   }
   logger.info("Released memory under pressure", {
      stoppedLoadWorkers,
      flushed,
      squeezedInstances: squeeze.squeezed,
      partiallySqueezedInstances: squeeze.partial,
      skippedBusyInstances: squeeze.skippedBusy,
      skippedLockedInstances: squeeze.skippedLocked,
      failedInstances: squeeze.failed,
      duckdbFreedBytes: squeeze.freedBytes,
      ...(outcome.unloaded ? { unloadedVersion: outcome.unloaded } : {}),
   });
   return outcome;
}
