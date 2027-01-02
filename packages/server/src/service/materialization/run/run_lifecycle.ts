// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A run's state machine and its life in this process ({@link RunLifecycle}):
 * every status change through the transitions `VALID_TRANSITIONS` admits,
 * cooperative cancellation, and a background run's settle, recording its
 * terminal status and its failure. Read by the materialization service, the
 * manifest committer and the reclaimer.
 *
 * Effects: writes the run store, logs a failed or cancelled run (secrets
 * redacted). In-process only: a run on another
 * process cannot be cancelled from here.
 */

import { BuildCancelledError } from "../domain/build_cancelled";
import {
   InvalidStateTransitionError,
   MaterializationConflictError,
   MaterializationNotFoundError,
} from "../../../errors";
import { classifyRunFailure, failedRunManifestOf } from "./build_failure_class";
import { logger } from "../../../logger";
import { redactSecrets } from "../../../redaction";
import {
   Materialization,
   MaterializationUpdate,
   INTERRUPTED_RUN_METADATA,
   RUN_TIMED_OUT_CODE,
   SHUTDOWN_INTERRUPTED_RUN_ERROR,
} from "../../../storage/DatabaseInterface";
import type { RunStore } from "../host";
import { errMessage } from "../../../utils";
import { withheldFatalMessage } from "../../../duckdb_fatal";
import { MaterializationStatus } from "../domain/types";
import {
   interruptedByShutdown,
   ShutdownInterruptError,
   VALID_TRANSITIONS,
} from "./run_status";
import { errorCodeOf } from "../../../error_code";
import { runFailureReported } from "./run_telemetry";
import { locks } from "../../locks";
import { settings } from "../../../settings";
import {
   trackedRunIds,
   LEASE_RENEW_INTERVAL_MS,
} from "../../../storage/duckdb/run_lease";

/**
 * How long a stopped run may take to unwind before the stop logs that it has
 * not. The stop never records the run itself: a run still in an await that
 * ignores the abort (a warehouse statement runs to completion) may still be
 * writing its tables or committing, so its slot stays held until it unwinds
 * and records CANCELLED, or until its lease lapses because its process died.
 */
export const STOP_UNWIND_WARN_MS = 10_000;

/** The `error` of a run `materialization.runTimeoutSeconds` ended. */
export const RUN_TIMED_OUT_ERROR =
   "Timed out: the run passed materialization.runTimeoutSeconds";

/** The clock and timers a run's lease and stop use; a spec injects its own. */
export interface RunTimers {
   /** Call `fn` every `ms` until the returned function is called. */
   every(ms: number, fn: () => void): () => void;
   /** Call `fn` once after `ms`, unless the returned function is called first. */
   after(ms: number, fn: () => void): () => void;
   /** Epoch millis. */
   now(): number;
}

const realTimers: RunTimers = {
   every(ms, fn) {
      const t = setInterval(fn, ms);
      t.unref?.();
      return () => clearInterval(t);
   },
   after(ms, fn) {
      const t = setTimeout(fn, ms);
      t.unref?.();
      return () => clearTimeout(t);
   },
   now: () => Date.now(),
};

/**
 * A run's state machine and its life in this process: every status change goes
 * through {@link transition}, which admits only the moves `VALID_TRANSITIONS`
 * lists; a background run is tracked here from start to settle so it can be
 * cancelled, and its terminal status is recorded when it throws.
 *
 * Cancellation is cooperative via AbortController, and in-process only.
 */
export class RunLifecycle {
   /** In-flight runs, so they can be cancelled. In-process only. */
   readonly runningAbortControllers = new Map<string, AbortController>();
   /** Each in-flight run's package, and its settle. */
   private readonly runningPackages = new Map<
      string,
      { environmentName: string; packageName: string; settled: Promise<void> }
   >();

   /**
    * The runs {@link abortPackageRuns} aborted: their package is being
    * deleted or unloaded, so the tables they wrote have no run to serve
    * them. Cleared when the run settles.
    */
   private readonly retiring = new Set<string>();

   /** Every run's settle, from hand-off, so a shutdown can wait for them. */
   private readonly settles = new Map<string, Promise<void>>();

   /** Set once a shutdown has interrupted the runs: a run or create that begins after it is interrupted at once. */
   private shuttingDown = false;

   /** Each create whose run has not started yet, so a retiring package's abort reaches it. */
   private readonly creating = new Set<{
      environmentName: string;
      packageName: string;
      controller: AbortController;
      settled: Promise<void>;
   }>();

   constructor(
      private readonly repository: () => RunStore,
      private readonly timers: RunTimers = realTimers,
      private readonly options: {
         renewIntervalMs?: number;
         stopWarnMs?: number;
      } = {},
   ) {}

   /**
    * Register a create of `owner`'s run before the create's first await, so
    * {@link abortPackageRuns} aborts it as it aborts a running run: the
    * create reads `signal` once its record is written and, aborted, records
    * CANCELLED rather than start the run. `done` ends the registration, once
    * the create has started its run (which the abort then reaches as a run)
    * or given up; the abort's settle waits for it.
    */
   beginCreate(owner: { environmentName: string; packageName: string }): {
      signal: AbortSignal;
      done: () => void;
   } {
      const controller = new AbortController();
      let done!: () => void;
      const settled = new Promise<void>((resolve) => {
         done = resolve;
      });
      const entry = { ...owner, controller, settled };
      this.creating.add(entry);
      // A create that begins once the shutdown has interrupted the runs
      // starts none: it records its run interrupted instead.
      if (this.shuttingDown) controller.abort(new ShutdownInterruptError());
      return {
         signal: controller.signal,
         done: () => {
            this.creating.delete(entry);
            done();
         },
      };
   }

   validateTransition(
      current: MaterializationStatus,
      next: MaterializationStatus,
   ): void {
      if (!VALID_TRANSITIONS[current].includes(next)) {
         throw new InvalidStateTransitionError(
            `Cannot transition from ${current} to ${next}`,
         );
      }
   }

   /**
    * Move a run to `next`. The write lands only while the run's status
    * admits `next` (one conditional statement); the record is read only on a
    * miss, to say why.
    */
   async transition(
      id: string,
      next: MaterializationStatus,
      extra?: Omit<MaterializationUpdate, "status">,
   ): Promise<Materialization> {
      const updated = await this.transitionWhere(id, next, extra);
      if (updated === null) {
         // Admitted now, but not when written: it moved meanwhile.
         throw new InvalidStateTransitionError(
            `Cannot transition to ${next}: materialization ${id} changed while it was written`,
         );
      }
      return updated;
   }

   /**
    * {@link transition}, landing only while the run's package's `latest` is
    * `version` (or unset), read in the same statement as the write: null,
    * with nothing written, when `latest` has moved off it.
    */
   async transitionWhileLatest(
      id: string,
      next: MaterializationStatus,
      extra: Omit<MaterializationUpdate, "status">,
      version: string,
   ): Promise<Materialization | null> {
      return this.transitionWhere(id, next, extra, version);
   }

   /**
    * The conditional write {@link transition} and
    * {@link transitionWhileLatest} share. Throws when the run is gone or its
    * status does not admit `next`; null when the status admits it but the
    * write missed anyway (it moved meanwhile, or `latest` did).
    */
   private async transitionWhere(
      id: string,
      next: MaterializationStatus,
      extra: Omit<MaterializationUpdate, "status"> | undefined,
      whileLatest?: string,
   ): Promise<Materialization | null> {
      const updated = await this.repository().updateMaterializationFrom(
         id,
         { status: next, ...extra },
         statusesInto(next),
         whileLatest,
      );
      if (updated === null) {
         const current = await this.repository().getMaterializationById(id);
         if (!current) {
            throw new MaterializationNotFoundError(
               `Materialization ${id} not found`,
            );
         }
         this.validateTransition(current.status, next);
         return null;
      }
      // Debug: `materialization.run.finished` is the run's terminal event.
      logger.debug("Materialization transition", {
         runId: id,
         packageName: updated?.packageName,
         to: next,
      });
      return updated;
   }

   /**
    * Cancel a run that has not settled: abort it when it runs in this process,
    * which records CANCELLED when it unwinds, otherwise record CANCELLED now.
    * Returns the updated record, or undefined when the run was aborted.
    */
   async cancel(id: string): Promise<Materialization | undefined> {
      const abortController = this.runningAbortControllers.get(id);
      if (abortController) {
         // The run records CANCELLED itself as it unwinds, and only then
         // frees its slot. Recording it here instead would free the slot
         // while the run may still write: a second build of the package
         // would share its staging tables, and a commit already under way
         // would bind tables under a CANCELLED record. So a run that has not
         // unwound after a while is reported, and keeps its slot.
         this.abortRunning(id, abortController);
         return undefined;
      }
      return this.transition(id, "CANCELLED", {
         completedAt: new Date(),
         error: "Cancelled",
      });
   }

   /** Pending stop warnings, cleared when their run settles. */
   private readonly stopWatches = new Map<string, () => void>();

   /**
    * Abort `id` as {@link cancel} does a run in this process, and warn if it
    * has not unwound after the grace. A second abort arms no second warning.
    */
   private abortRunning(id: string, abortController: AbortController): void {
      abortController.abort();
      if (this.stopWatches.has(id)) return;
      this.stopWatches.set(
         id,
         this.timers.after(this.options.stopWarnMs ?? STOP_UNWIND_WARN_MS, () =>
            this.warnStuckStop(id),
         ),
      );
   }

   /**
    * Arm `id`'s whole-run deadline, `materialization.runTimeoutSeconds`
    * (`0`: none): a run still running at it is aborted as a stop is, and
    * records FAILED with {@link RUN_TIMED_OUT_CODE}, not CANCELLED, which reads as
    * a person's stop. Returns the function that disarms it, and whether it
    * fired before anything else aborted the run.
    */
   private deadline(
      id: string,
      abortController: AbortController,
   ): { end: () => void; fired: () => boolean } {
      const seconds = settings.get("materialization.runTimeoutSeconds");
      if (seconds <= 0) return { end: () => {}, fired: () => false };
      let fired = false;
      const end = this.timers.after(seconds * 1000, () => {
         // Already stopped by hand: that stop stands.
         if (abortController.signal.aborted) return;
         fired = true;
         logger.warn("materialization.run.timed_out", {
            runId: id,
            runTimeoutSeconds: seconds,
         });
         this.abortRunning(id, abortController);
      });
      return { end, fired: () => fired };
   }

   private warnStuckStop(id: string): void {
      this.stopWatches.delete(id);
      if (!this.runningAbortControllers.has(id)) return;
      logger.warn(
         "A stopped materialization run has not unwound since its abort; its slot stays held until it does, or until a restart",
         { runId: id },
      );
   }

   /**
    * Keep `id`'s lease alive while it runs here. Each renewal also moves the
    * `updatedAt` of the run's targets in flight, the heartbeat a reader of
    * the run tells a live build from a stopped process by
    * (MaterializationRepository.renewLease). A renewal that finds the run
    * no longer active (stopped, or failed by a sweep after its lease lapsed)
    * aborts the run: it no longer owns its slot. A renewal that fails (the
    * store unreachable) is logged and retried at the next tick, and the run
    * goes on: the only sweep that could fail it spares the runs this process
    * tracks, so aborting it would protect nothing.
    * Returns the function that ends the heartbeat.
    */
   private heartbeat(id: string, abortController: AbortController): () => void {
      let renewing = false;
      return this.timers.every(
         this.options.renewIntervalMs ?? LEASE_RENEW_INTERVAL_MS,
         () => {
            if (renewing) return;
            renewing = true;
            // Through a promise from the start: the repository getter throws
            // once storage has closed, and a throw out of a timer callback
            // is uncaught.
            Promise.resolve()
               .then(() => this.repository().renewMaterializationLease(id))
               .then(async (held) => {
                  if (held) return;
                  // A run that committed (MANIFEST_FILE_READY) is no longer
                  // renewed but still owns what it is finishing: its rebind
                  // and reclaim. Only a run settled by someone else (a sweep
                  // or a stop) or gone has lost its slot.
                  const run =
                     await this.repository().getMaterializationById(id);
                  if (run?.status === "MANIFEST_FILE_READY") return;
                  logger.warn(
                     "A materialization run no longer holds its lease; aborting it",
                     { runId: id },
                  );
                  abortController.abort();
               })
               .catch((err) => {
                  logger.warn("Could not renew a run's lease", {
                     runId: id,
                     code: errorCodeOf(err),
                  });
               })
               .finally(() => {
                  renewing = false;
               });
         },
      );
   }

   /**
    * Abort every run of `packageName` in `environmentName` running in this
    * process, and every create of one not yet started, before this returns, so a package about to be unloaded starts
    * no further build. Resolves once each has settled (CANCELLED, or what it
    * reached first), or after `settleWithinMs`, whichever is sooner: a
    * statement already sent finishes on a database that ignores the abort,
    * and the run stops at its next check.
    */
   abortPackageRuns(
      environmentName: string,
      packageName: string,
      settleWithinMs: number,
   ): Promise<void> {
      const settles: Promise<void>[] = [];
      for (const [id, run] of this.runningPackages) {
         if (
            run.environmentName !== environmentName ||
            run.packageName !== packageName
         ) {
            continue;
         }
         // Before the abort, which the run may read as soon as it lands.
         this.retiring.add(id);
         this.runningAbortControllers.get(id)?.abort();
         settles.push(run.settled);
      }
      for (const create of this.creating) {
         if (
            create.environmentName !== environmentName ||
            create.packageName !== packageName
         ) {
            continue;
         }
         create.controller.abort();
         settles.push(create.settled);
      }
      if (settles.length === 0) return Promise.resolve();
      let timer: ReturnType<typeof setTimeout> | undefined;
      const bound = new Promise<void>((resolve) => {
         timer = setTimeout(resolve, settleWithinMs);
         timer.unref?.();
      });
      return Promise.race([
         Promise.all(settles).then(() => undefined),
         bound,
      ]).finally(() => clearTimeout(timer));
   }

   /**
    * Abort every run and create in this process: another process took the
    * store, so their records are its to settle.
    */
   abortAll(): void {
      for (const { controller } of this.creating) controller.abort();
      for (const [id, controller] of this.runningAbortControllers) {
         this.abortRunning(id, controller);
      }
   }

   /**
    * Whether `id` was aborted because its package is being deleted or
    * unloaded ({@link abortPackageRuns}), rather than stopped.
    */
   isRetiring(id: string): boolean {
      return this.retiring.has(id);
   }

   /**
    * What a run the shutdown interrupted records as it settles, over its
    * record's `metadata`: the interrupted code and `errorRetryable: true`.
    */
   interruptedSettle(
      metadata: Record<string, unknown> | null | undefined,
   ): Omit<MaterializationUpdate, "status"> {
      return {
         completedAt: new Date(),
         error: SHUTDOWN_INTERRUPTED_RUN_ERROR,
         metadata: { ...(metadata ?? {}), ...INTERRUPTED_RUN_METADATA },
      };
   }

   /**
    * What a shutdown does with the runs in this process, before the store
    * closes. First, with `drainMs` above 0, it waits up to `drainMs` for
    * every run (and every create not yet started) to settle on its own.
    * Then it aborts each one left, as a stop does, so the in-process
    * cancels fire (a BigQuery job's cancel, a Postgres cancel, a DuckDB
    * interrupt), and waits up to `cancelMs` for them to unwind. Each run it
    * aborted records FAILED with {@link SHUTDOWN_INTERRUPTED_RUN_ERROR}, never
    * CANCELLED. A run still unwound when the wait ends (a statement that
    * ignores its cancel) is left as it is: its record stays active, and the
    * next boot's open sweep settles it. Any run or create that begins after
    * the abort is interrupted at once. Never throws.
    */
   async stopForShutdown(options: {
      drainMs: number;
      cancelMs: number;
   }): Promise<void> {
      if (options.drainMs > 0 && this.runsInFlight > 0) {
         logger.info(
            "Shutdown: waiting for materialization runs to finish before interrupting them",
            { runs: this.runsInFlight, drainMs: options.drainMs },
         );
         await this.waitForRuns(options.drainMs);
      }
      this.shuttingDown = true;
      // Only what is still running: a run or create already aborted (a stop,
      // its package's retirement) keeps that first cause, and its outcome.
      let aborted = 0;
      for (const controller of [
         ...this.runningAbortControllers.values(),
         ...[...this.creating].map((c) => c.controller),
      ]) {
         if (controller.signal.aborted) continue;
         controller.abort(new ShutdownInterruptError());
         aborted++;
      }
      if (aborted === 0 && this.runsInFlight === 0) return;
      logger.info("Shutdown: interrupted the materialization runs in flight", {
         runs: aborted,
         cancelMs: options.cancelMs,
      });
      await this.waitForRuns(options.cancelMs);
      if (this.runsInFlight > 0) {
         logger.warn(
            "Shutdown: materialization runs had not unwound when the wait ended; the next boot settles them",
            { runs: this.runsInFlight, runIds: [...this.settles.keys()] },
         );
      }
   }

   /**
    * Wait until no run or create is in flight, or `ms` has passed. Runs that
    * begin meanwhile are waited for too. The timer is not unref'd: a
    * shutdown waiting on it must keep the process alive.
    */
   private async waitForRuns(ms: number): Promise<void> {
      const deadline = Date.now() + ms;
      while (this.runsInFlight > 0) {
         const left = deadline - Date.now();
         if (left <= 0) return;
         const pending = [
            ...this.settles.values(),
            ...[...this.creating].map((c) => c.settled),
         ];
         let timer: ReturnType<typeof setTimeout> | undefined;
         await Promise.race([
            Promise.all(pending),
            new Promise<void>((resolve) => {
               timer = setTimeout(resolve, left);
            }),
         ]).finally(() => clearTimeout(timer));
      }
   }

   /** The single-active conflict error, with the winning run's id when known. */
   activeConflict(
      packageName: string,
      activeId?: string,
      activeVersion?: string | null,
   ): MaterializationConflictError {
      const suffix = activeId
         ? activeVersion
            ? ` (${activeId}, building version ${activeVersion})`
            : ` (${activeId})`
         : "";
      return new MaterializationConflictError(
         `Package ${packageName} already has an active materialization${suffix}`,
         activeId
            ? {
                 materializationId: activeId,
                 ...(activeVersion ? { version: activeVersion } : {}),
              }
            : undefined,
      );
   }

   /** Whether a shutdown has interrupted the runs: nothing new should start. */
   get interrupting(): boolean {
      return this.shuttingDown;
   }

   /**
    * Runs this process is running now, each from the moment it is handed to
    * {@link runInBackground} until it settles: what the memory governor's
    * stuck rule reads, so an extract-only run and a run still claiming its
    * tables count too.
    */
   get runsInFlight(): number {
      // A create counts from its registration, before its first await, too.
      // One handed off and not yet `done` is counted twice for a moment,
      // which the governor's "anything in flight" test does not mind.
      return this.runningAbortControllers.size + this.creating.size;
   }

   runInBackground(
      id: string,
      run: (signal: AbortSignal) => Promise<void>,
      // Called once the run has settled and its final status is recorded.
      onSettled?: () => void,
      // The run's package, so unloading it aborts the run.
      owner?: { environmentName: string; packageName: string },
   ): void {
      const abortController = new AbortController();
      this.runningAbortControllers.set(id, abortController);
      trackedRunIds.add(id);
      // Handed off after the shutdown interrupted the runs: interrupted at once.
      if (this.shuttingDown)
         abortController.abort(new ShutdownInterruptError());
      const endHeartbeat = this.heartbeat(id, abortController);
      const deadline = this.deadline(id, abortController);

      // The run holds nothing its starter holds (a publish's or a route's
      // locks): it takes its own, by rank.
      let settled!: Promise<void>;
      locks.detach(
         () =>
            (settled = run(abortController.signal)
               .catch(async (err) => {
                  // Per-source failures arrive already redacted. A whole-run throw has
                  // no connection to redact against but can still echo a DSN, so
                  // redactSecrets (which needs none) is the floor for log and record,
                  // storage paths included: the record is read back by callers.
                  // A DuckDB INTERNAL or FATAL error's text is withheld, as a
                  // source's is.
                  const message =
                     withheldFatalMessage(err) ??
                     redactSecrets(errMessage(err));
                  const { aborted, timedOut, interrupted, cancelled } =
                     endingOf(abortController.signal, deadline.fired());
                  const next = cancelled ? "CANCELLED" : "FAILED";
                  const code = timedOut ? RUN_TIMED_OUT_CODE : errorCodeOf(err);
                  const retryable = retryableOf(err, aborted, timedOut);
                  // Publisher never serves or binds it: every reader that binds or
                  // reuses a run counts MANIFEST_FILE_READY runs only. A host may
                  // still bind the sources it reused, from its own records.
                  const failed = aborted ? undefined : failedRunManifestOf(err);
                  const extra: Record<string, unknown> = {
                     ...(retryable !== undefined
                        ? { errorRetryable: retryable }
                        : {}),
                     // Interrupted, its inputs say nothing of why: a
                     // retry can succeed.
                     ...(interrupted ? INTERRUPTED_RUN_METADATA : {}),
                     // A cancel that raced a genuine failure records "Cancelled" as
                     // the run's error, and the logs carry only its code: the real
                     // message is kept here, on the record.
                     ...(cancelled && !isOwnCancellation(err)
                        ? { errorAtCancel: message }
                        : {}),
                     ...(timedOut
                        ? { timedOut: true, errorCode: RUN_TIMED_OUT_CODE }
                        : {}),
                     // Refused sources its `failures` does not report (one beside
                     // another source's failure on its address), as a committed
                     // run records them.
                     ...(failed?.refusedSources
                        ? { refusedSources: failed.refusedSources }
                        : {}),
                     ...failed?.omitted,
                  };
                  // A background throw answers no request, so log it (with the
                  // stack's frames) or it is invisible in the server's output,
                  // unless the run's own `materialization.run.finished` reported it
                  // already. Its code, never its message: a whole-run failure joins
                  // its sources' driver errors, which can quote SQL or a value. The
                  // message is on the run's record either way.
                  const report = () => {
                     if (runFailureReported(err) && !timedOut) return;
                     if (timedOut || interrupted) {
                        // Not a defect; a timeout was warned when it fired.
                        logger.info(
                           timedOut
                              ? "Materialization run failed"
                              : "Materialization run interrupted by the shutdown",
                           { runId: id, code },
                        );
                     } else if (cancelled) {
                        logger.info("Materialization run cancelled", {
                           runId: id,
                           code,
                        });
                     } else {
                        logger.error("Materialization run failed", {
                           runId: id,
                           code,
                           stack: stackFrames(err),
                        });
                     }
                  };
                  try {
                     // Read only for the metadata the settle merges into. A failed
                     // read never costs the status write, which would leave the run
                     // active and block the package's next one.
                     let metadata: Record<string, unknown> | undefined;
                     if (Object.keys(extra).length > 0) {
                        try {
                           const current =
                              await this.repository().getMaterializationById(
                                 id,
                              );
                           metadata = {
                              ...(current?.metadata ?? {}),
                              ...extra,
                           };
                        } catch (readErr) {
                           logger.warn(
                              "Could not read a run's record; recording its status without its metadata",
                              { runId: id, code: errorCodeOf(readErr) },
                           );
                        }
                     }
                     // The settle is a transition like any other: a record already
                     // terminal (this run's manifest committed before a late throw,
                     // or another process stopped it) is kept, and the late throw
                     // is not reported as the run's failure.
                     const settled =
                        await this.repository().updateMaterializationFrom(
                           id,
                           {
                              status: next,
                              completedAt: new Date(),
                              error: timedOut
                                 ? RUN_TIMED_OUT_ERROR
                                 : cancelled
                                   ? "Cancelled"
                                   : interrupted
                                     ? SHUTDOWN_INTERRUPTED_RUN_ERROR
                                     : message,
                              ...(metadata ? { metadata } : {}),
                              ...(failed
                                 ? {
                                      // No `builtAt`: nothing was built. The
                                      // run's `completedAt` says when it ended.
                                      manifest: {
                                         entries: {},
                                         failures: failed.failures,
                                         strict: false,
                                      },
                                   }
                                 : {}),
                           },
                           statusesInto(next),
                        );
                     if (settled !== null) {
                        report();
                     } else {
                        const now = await this.repository()
                           .getMaterializationById(id)
                           .catch(() => undefined);
                        logger.warn(
                           now
                              ? "Materialization run threw after its status was recorded; keeping it"
                              : "Materialization run threw after its record was deleted",
                           {
                              runId: id,
                              ...(now ? { status: now.status } : {}),
                              code,
                              stack: stackFrames(err),
                           },
                        );
                     }
                  } catch (transitionErr) {
                     report();
                     logger.error("Failed to record materialization failure", {
                        runId: id,
                        code,
                        transitionErrorCode: errorCodeOf(transitionErr),
                     });
                  }
               })
               .finally(() => {
                  endHeartbeat();
                  deadline.end();
                  trackedRunIds.delete(id);
                  this.stopWatches.get(id)?.();
                  this.stopWatches.delete(id);
                  this.runningAbortControllers.delete(id);
                  this.runningPackages.delete(id);
                  this.retiring.delete(id);
                  this.settles.delete(id);
                  onSettled?.();
               })),
      );
      this.settles.set(id, settled);
      if (owner) this.runningPackages.set(id, { ...owner, settled });
   }
}

/**
 * How a run that threw ended. Ended by its deadline
 * (`materialization.runTimeoutSeconds`), or aborted by the shutdown, it
 * FAILED, since no one asked for it to stop; aborted otherwise, it was
 * stopped (CANCELLED).
 */
function endingOf(
   signal: AbortSignal,
   deadlineFired: boolean,
): {
   aborted: boolean;
   timedOut: boolean;
   interrupted: boolean;
   cancelled: boolean;
} {
   const aborted = signal.aborted;
   const timedOut = deadlineFired;
   const interrupted = !timedOut && interruptedByShutdown(signal);
   return {
      aborted,
      timedOut,
      interrupted,
      cancelled: aborted && !interrupted && !timedOut,
   };
}

/**
 * Whether retrying the run could help, for a consumer that decides on
 * retries. A run that built nothing also records each source's own answer,
 * in its manifest's `failures`; any other failed run commits no manifest.
 * Omitted when unclassified, and for a cancel, which was asked for. An
 * interrupted run's is `true`, with its code (INTERRUPTED_RUN_METADATA); a
 * timed-out run's `false`: it would likely run as long again.
 */
function retryableOf(
   err: unknown,
   aborted: boolean,
   timedOut: boolean,
): boolean | undefined {
   if (timedOut) return false;
   return aborted ? undefined : classifyRunFailure(err);
}

/** The statuses `VALID_TRANSITIONS` admits a move to `next` from. */
function statusesInto(next: MaterializationStatus): MaterializationStatus[] {
   return (Object.keys(VALID_TRANSITIONS) as MaterializationStatus[]).filter(
      (from) => VALID_TRANSITIONS[from].includes(next),
   );
}

/**
 * Whether `err` is the build loop's own answer to the cancel (it checks the
 * signal between sources and after the last, before any whole-run failure is
 * judged, so a cancelled run always ends in this error), rather than a
 * failure the cancel raced.
 */
function isOwnCancellation(err: unknown): boolean {
   return err instanceof BuildCancelledError;
}

/**
 * An error's stack frames without the message it opens with: where a failure
 * was thrown, for a log that may not carry what it said. The message is cut
 * off by its own text, since a line of it (a quoted row value) can look like
 * a frame. A stack whose header is not the message, because the message
 * changed after the stack was read, gives no frames.
 */
export function stackFrames(err: unknown): string | undefined {
   if (!(err instanceof Error) || typeof err.stack !== "string") {
      return undefined;
   }
   const { stack, message } = err;
   // With no message, the header is the error's name alone.
   const at = message === "" ? 0 : stack.indexOf(message);
   const end = message === "" ? stack.indexOf("\n") : at + message.length;
   if (
      at < 0 ||
      end < 0 ||
      stack.slice(0, at).includes("\n") ||
      (end < stack.length && stack[end] !== "\n")
   ) {
      return undefined;
   }
   const frames = stack
      .slice(end)
      .split("\n")
      .filter((line) => /^\s+at /.test(line));
   return frames.length > 0 ? frames.join("\n") : undefined;
}
