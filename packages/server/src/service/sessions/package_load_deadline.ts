// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One deadline per package load (`packageLoad.timeoutMs`), carried through the
 * load's async call chain the way the session scope is, until the package is
 * committed: from a request's arrival, or for a load nobody waits on from when
 * a worker takes its job ({@link loadDispatchHandle}). At the deadline,
 * or when the client of a publish or reload goes away, the load's signal
 * aborts, and everything the load is doing stops:
 *
 * - its fetch (git, GCS, S3, Azure), which takes the signal;
 * - its wait for the package lock ({@link waitUnlessAborted});
 * - its package-load job, removed from the queue or its worker terminated
 *   (`PackageLoadPool.loadPackage`);
 * - every Postgres statement it sent, cancelled on the database by the
 *   session broker, since the load runs under `withSessionScope({ signal })`;
 * - the main thread's work after the compile, which checks the signal between
 *   phases ({@link enterLoadPhase});
 * - and its commit ({@link commitLoad}), which refuses once aborted, so a
 *   cancelled load never commits.
 *
 * Nested entries share the outermost load's deadline: a publish route's wraps
 * the environment's, which wraps `Package.create`'s. A load started after the
 * enclosing one committed (a manifest bind's recompile) gets its own.
 */

import { AsyncLocalStorage } from "node:async_hooks";
import { PackageLoadTimeoutError } from "../../errors";
import { logger } from "../../logger";
import { settings } from "../../settings";
import {
   WAIT_DEADLINE_GRACE_MS,
   withSessionScope,
   withSessionScopeSync,
} from "./scope";
import type { Lock } from "../locks";

/** One load's deadline, shared by every entry nested in it. */
interface LoadDeadline {
   readonly packageName: string;
   readonly signal: AbortSignal;
   /**
    * When it passes, on `performance.now()`; undefined until it is armed (a
    * load nobody waits on, until a worker takes its job).
    */
   deadlineAt: number | undefined;
   /** Starts the deadline at `startedAt`, once; later calls do nothing. */
   arm(startedAt: number): void;
   /**
    * Cancels the load now if its deadline has passed, though its timer has
    * not fired yet (synchronous work, or a chain of microtasks, ran past it).
    */
   expire(): void;
   /** What the load is doing now, in words, for the timeout's message. */
   phase: string;
   /** Set by {@link commitLoad}: the deadline no longer applies. */
   committed: boolean;
   /**
    * The error the load failed with before it was cancelled
    * ({@link noteLoadFailure}): answered as it is, though the deadline then
    * passes during the failure's cleanup.
    */
   failure?: unknown;
   /**
    * Set once its entry has returned or thrown: work the load scheduled and
    * that runs later (a background retry's timer) is not part of it.
    */
   settled: boolean;
   /** Stops the deadline's timer and the disconnect listener. */
   disarm(): void;
}

const frames = new AsyncLocalStorage<LoadDeadline>();

/** The longest delay a timer takes; a longer one fires at once. */
export const MAX_TIMER_MS = 2_147_483_647;

/**
 * Run `due` at `deadlineAt` (on `performance.now()`), in steps no longer than
 * a timer takes: Node fires a longer delay at once. `current` is told each
 * step's timer, the one to clear.
 */
export function scheduleAt(
   deadlineAt: number,
   due: () => void,
   current: (timer: ReturnType<typeof setTimeout>) => void,
   setTimer: typeof setTimeout = setTimeout,
): void {
   current(
      setTimer(
         () => {
            if (performance.now() < deadlineAt) {
               scheduleAt(deadlineAt, due, current, setTimer);
            } else {
               due();
            }
         },
         Math.min(MAX_TIMER_MS, Math.max(0, deadlineAt - performance.now())),
      ),
   );
}

/** The load the current call runs in, while it has neither committed nor ended. */
function activeLoad(): LoadDeadline | undefined {
   const load = frames.getStore();
   return load && !load.committed && !load.settled ? load : undefined;
}

/** The signal of the load the current call runs in, if any. */
export function packageLoadSignal(): AbortSignal | undefined {
   return activeLoad()?.signal;
}

/**
 * When the load the current call runs in must end, as epoch ms (`Date.now()`
 * time), or undefined outside a load or before its deadline is armed: how
 * long a catalog read the session broker turned away may keep retrying.
 */
export function packageLoadDeadlineEpochMs(): number | undefined {
   const at = activeLoad()?.deadlineAt;
   return at === undefined ? undefined : Date.now() + (at - performance.now());
}

/**
 * What the pool calls when a worker takes the current load's job, from the
 * dispatch's own async context: the load enters `phase`, a load nobody
 * waits on starts its deadline now, and it returns when the deadline passes
 * (on `performance.now()`), for the job's kill timer. Undefined outside a
 * load.
 */
export function loadDispatchHandle(
   phase = "compiling",
): (() => number | undefined) | undefined {
   const load = activeLoad();
   if (!load) return undefined;
   return () => {
      // A worker freed after the deadline passed, before its timer fired:
      // the load is late, not compiling.
      load.expire();
      if (load.committed || load.signal.aborted) return load.deadlineAt;
      load.phase = phase;
      load.arm(performance.now());
      return load.deadlineAt;
   };
}

/**
 * `fn` as one package load, bounded by `packageLoad.timeoutMs`. A request
 * load (a publish, a dry run, a reload, an MCP reload) passes `startedAt`, its
 * arrival, and its deadline runs from then: its waits for the lock and for a
 * worker count. A load nobody waits on (a boot load, a watch recompile, a
 * background retry, a lazy first load, a bind's recompile) passes none, and
 * its deadline starts when a worker takes its job, so a deep queue at boot
 * does not time out the packages at its end. Inside a load that has not
 * committed, `fn` runs under that load's deadline instead. `disconnect` is a
 * client's: its abort cancels the load as the deadline does, with its own
 * reason, which the caller recognizes to log the load as cancelled.
 */
export async function withPackageLoadDeadline<T>(
   packageName: string,
   fn: () => Promise<T>,
   options: { disconnect?: AbortSignal; startedAt?: number } = {},
): Promise<T> {
   const outer = activeLoad();
   if (outer) return fn();

   const timeoutMs = settings.get("packageLoad.timeoutMs");
   const controller = new AbortController();
   const { disconnect } = options;
   const onDisconnect = () => {
      if (!load.committed) controller.abort(disconnect?.reason);
   };
   let timer: ReturnType<typeof setTimeout> | undefined;
   let disarmed = false;
   const load: LoadDeadline = {
      packageName,
      signal: controller.signal,
      deadlineAt: undefined,
      arm: (startedAt) => {
         if (load.deadlineAt !== undefined || disarmed) return;
         load.deadlineAt = startedAt + timeoutMs;
         scheduleAt(
            load.deadlineAt,
            () => load.expire(),
            (handle) => (timer = handle),
         );
      },
      expire: () => {
         if (
            load.committed ||
            load.deadlineAt === undefined ||
            controller.signal.aborted ||
            performance.now() < load.deadlineAt
         ) {
            return;
         }
         controller.abort(
            new PackageLoadTimeoutError(
               packageName,
               load.phase,
               "packageLoad.timeoutMs",
               timeoutMs,
            ),
         );
      },
      phase: "starting",
      committed: false,
      settled: false,
      disarm: () => {
         disarmed = true;
         clearTimeout(timer);
         disconnect?.removeEventListener("abort", onDisconnect);
      },
   };
   if (options.startedAt !== undefined) load.arm(options.startedAt);
   if (disconnect?.aborted) onDisconnect();
   else disconnect?.addEventListener("abort", onDisconnect, { once: true });
   try {
      return await frames.run(load, () =>
         // Its statements wait for a session until its deadline once it
         // starts, never sessions.waitMs (docs/database-sessions.md §4).
         withSessionScope(
            {
               signal: controller.signal,
               // Past the deadline by a grace, so the load's own timeout
               // answers first rather than a race with the broker's wait.
               // Once the load commits or ends, work it scheduled (an unread
               // table's retry) waits on its own bound, not this cutoff.
               waitUntil: () =>
                  load.deadlineAt === undefined ||
                  load.committed ||
                  load.settled
                     ? undefined
                     : load.deadlineAt + WAIT_DEADLINE_GRACE_MS,
            },
            async () => {
               load.signal.throwIfAborted();
               const result = await fn();
               // A load cancelled while it finished (a dry run's cleanup) is
               // answered as cancelled, unless it committed before.
               if (!load.committed) {
                  // Past its deadline though its timer has not run yet: as late.
                  load.expire();
                  load.signal.throwIfAborted();
               }
               return result;
            },
         ),
      );
   } catch (error) {
      // A step the abort stopped fails with its own error (a cancelled
      // statement, a terminated worker): the load answers why it stopped.
      if (
         controller.signal.aborted &&
         !load.committed &&
         load.failure !== error &&
         !namesWhatStays(error, controller.signal.reason)
      ) {
         throw controller.signal.reason;
      }
      throw error;
   } finally {
      load.settled = true;
      load.disarm();
   }
}

/**
 * Whether `error` is the load's own timeout with what it leaves behind named
 * (a stored contract, say), which the bare timeout the abort carried would
 * lose.
 */
function namesWhatStays(error: unknown, reason: unknown): boolean {
   return (
      error instanceof PackageLoadTimeoutError &&
      reason instanceof PackageLoadTimeoutError &&
      error.retained !== undefined &&
      reason.retained === undefined
   );
}

/**
 * Enter `phase` of the current load, unless it was cancelled: then throws
 * why. Called between the load's phases, so a cancelled load stops at the
 * next one rather than running to its end.
 */
export function enterLoadPhase(phase: string): void {
   const load = activeLoad();
   if (!load) return;
   load.expire();
   load.signal.throwIfAborted();
   load.phase = phase;
}

/**
 * Throws why the current load was cancelled, if it was. For a step that
 * does not change the phase.
 */
export function throwIfLoadAborted(): void {
   const load = activeLoad();
   load?.expire();
   load?.signal.throwIfAborted();
}

/**
 * The current load commits now: throws why if it was cancelled, else the
 * deadline stops applying, so a load is either cancelled or committed, never
 * both. Call it synchronously before the commit's first change.
 */
export function commitLoad(): void {
   const load = activeLoad();
   if (!load) return;
   load.expire();
   load.signal.throwIfAborted();
   load.committed = true;
   load.phase = "committed";
   load.disarm();
}

/**
 * `waiting`, unless the current load is cancelled first: then rejects with
 * why, and `abandon` gets the value if it arrives later (a lock, to release).
 * While it waits the load's phase is `phase`, and is restored after.
 */
export async function waitUnlessAborted<T>(
   /** The load's phase while it waits; undefined leaves it as it is. */
   phase: string | undefined,
   waiting: Promise<T>,
   abandon: (value: T) => void,
): Promise<T> {
   const load = activeLoad();
   if (!load) return waiting;
   if (load.signal.aborted) {
      // Already cancelled: what `waiting` gets (a lock it already asked for)
      // is handed back as soon as it arrives, never left held.
      waiting.then(abandon, () => undefined);
      throw load.signal.reason;
   }
   const before = load.phase;
   if (phase !== undefined) load.phase = phase;
   let onAbort: (() => void) | undefined;
   const aborted = new Promise<never>((_, reject) => {
      onAbort = () => reject(load.signal.reason);
      load.signal.addEventListener("abort", onAbort, { once: true });
   });
   try {
      return await Promise.race([waiting, aborted]);
   } catch (error) {
      if (load.signal.aborted) {
         waiting.then(abandon, () => undefined);
      }
      throw error;
   } finally {
      if (onAbort) load.signal.removeEventListener("abort", onAbort);
      if (!load.signal.aborted && phase !== undefined) load.phase = before;
   }
}

/**
 * `fn`, synchronously, outside any load and its session signal: for work a
 * load starts that outlives it (a worker, a background retry's timer), which
 * the load's deadline or cancellation must not reach.
 */
export function outsideAnyLoad<T>(fn: () => T): T {
   return frames.exit(() => withSessionScopeSync({ signal: undefined }, fn));
}

/**
 * A setter of the current load's phase, for a step that changes it later from
 * another async context (a queued job its dispatch starts).
 */
export function loadPhaseSetter(): ((phase: string) => void) | undefined {
   const load = activeLoad();
   if (!load) return undefined;
   return (phase) => {
      if (!load.committed && !load.signal.aborted) load.phase = phase;
   };
}

/**
 * `fn` outside the current load and its signal: for a failed load's own
 * cleanup, which must run whole even though the load was cancelled (a read
 * that decides what the copy still serving keeps serving).
 */
export function outsideLoadSignal<T>(fn: () => Promise<T>): Promise<T> {
   return frames.exit(() => withSessionScope({ signal: undefined }, fn));
}

/**
 * Log a failed load at the level its cause deserves: a load its client
 * cancelled at `info`, since nothing failed; one past its deadline at `warn`,
 * since its 504 or its `loadErrors` entry is the report; anything else at
 * `error`, as before. `fields` are the line's fields, its error included.
 */
export function logLoadFailure(
   summary: string,
   fields: Record<string, unknown>,
): void {
   const load = frames.getStore();
   // A load that failed for its own reason before it was cancelled is
   // logged as the failure it is.
   if (
      load &&
      !load.committed &&
      load.signal.aborted &&
      load.failure === undefined
   ) {
      if (load.signal.reason instanceof PackageLoadTimeoutError) {
         logger.warn(summary, fields);
      } else {
         logger.info(`${summary}: the load was cancelled`, fields);
      }
      return;
   }
   logger.error(summary, fields);
}

/**
 * `fn` holding `mutex`, whose wait ends when the current load is cancelled
 * ({@link waitUnlessAborted}): a lock granted after that is released at once,
 * never held. Outside a load, the wait is as long as it takes.
 */
export async function runExclusiveUnlessAborted<T>(
   lock: Pick<Lock, "acquire"> & Partial<Pick<Lock, "holding">>,
   phase: string,
   fn: () => Promise<T>,
): Promise<T> {
   const release = await waitUnlessAborted(phase, lock.acquire(), (late) =>
      late(),
   );
   try {
      // Granted just as the load was cancelled: the lock goes back without
      // the work starting.
      throwIfLoadAborted();
      return await (lock.holding ? lock.holding(fn) : fn());
   } finally {
      release();
   }
}

/**
 * `fn` as a package load a request asked for (a publish, a dry run, a
 * reload): its deadline runs from `startedAt`, the request's arrival, and the
 * client's `disconnect` cancels it. Every route that publishes or reloads,
 * its legacy aliases included, goes through this.
 */
export function withRequestLoadDeadline<T>(
   packageName: string,
   disconnect: AbortSignal | undefined,
   fn: () => Promise<T>,
   startedAt: number = performance.now(),
): Promise<T> {
   return withPackageLoadDeadline(packageName, fn, {
      ...(disconnect && { disconnect }),
      startedAt,
   });
}

/**
 * Whether the current load was cancelled by its client (a disconnect), not
 * stopped at its deadline: for a caller classifying how the load ended,
 * whichever error the cancel surfaced as (a cancelled statement, say).
 */
export function loadCancelledByClient(): boolean {
   const load = frames.getStore();
   return (
      load !== undefined &&
      !load.committed &&
      load.signal.aborted &&
      !(load.signal.reason instanceof PackageLoadTimeoutError) &&
      // A load that failed for its own reason before the client went.
      load.failure === undefined
   );
}

/**
 * A request body's package name as a load's label, for its messages only:
 * never coerced (an object's own `toString` would run, or throw), since the
 * controller validates the name and answers 400 for one that is not a
 * string.
 */
export function loadLabelOf(name: unknown): string {
   return typeof name === "string" ? name : "";
}

/**
 * The current load has failed with `error` for its own reason, before any
 * cancel: call it first thing in a failure's handler, before awaiting its
 * cleanup, so a deadline that passes during that cleanup does not replace a
 * load error (an invalid manifest, a compile error) with a timeout.
 */
export function noteLoadFailure(error: unknown): void {
   const load = activeLoad();
   if (load && !load.signal.aborted && load.failure === undefined) {
      load.failure = error;
   }
}
