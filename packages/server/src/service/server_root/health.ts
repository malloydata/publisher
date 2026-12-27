// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Kubernetes health probes (`/health`, `/health/liveness`, `/health/readiness`)
 * and the graceful shutdown on SIGTERM, SIGINT (Ctrl+C) and SIGBREAK (Ctrl+Break).
 */

import { Express, NextFunction, Request, Response } from "express";
import { Server } from "http";
import { components } from "../../api";
import type { ErrorReason, ErrorRetry, ErrorScope } from "../../errors";
import { errorCodeOf } from "../../error_code";
import { configuredBearerTokens, tokenCheck } from "../../listener_auth";
import { isStoreUnrecoverable } from "../../liveness";
import { logger } from "../../logger";
import {
   invalidBooleanMessage,
   parseBooleanParam,
} from "../../query_param_utils";
import { assertTestSeam } from "../../test_seam";
export type OperationalState =
   components["schemas"]["ServerStatus"]["operationalState"];

let operationalState: OperationalState = "initializing" as OperationalState;
let ready: boolean = false;
let preGracefulShutdownCompleted: boolean = false;
/** True while the memory governor is stuck; see {@link setMemoryStuckProbe}. */
let memoryStuck: () => boolean = () => false;

/**
 * Let readiness fail while the memory governor is stuck on memory it cannot
 * release (`PackageMemoryGovernor.isStuck`), so the orchestrator routes
 * elsewhere. `null` detaches it.
 */
export function setMemoryStuckProbe(probe: (() => boolean) | null): void {
   memoryStuck = probe ?? (() => false);
}

/** False while the store's Postgres database (store.postgresUrl) cannot be reached. */
let catalogReachable: () => boolean = () => true;

/**
 * Let readiness fail while the catalog cannot be reached
 * (`StorageManager.catalogReachable`), so the orchestrator routes elsewhere
 * until it answers again; liveness stays up, since restarting does not bring
 * the database back. `null` detaches it.
 */
export function setCatalogReachableProbe(probe: (() => boolean) | null): void {
   catalogReachable = probe ?? (() => true);
}

/** Stops the OpenTelemetry SDK; see {@link setTelemetryShutdown}. */
let shutdownTelemetry: () => Promise<void> = async () => {};

/**
 * What a graceful shutdown calls to stop the OpenTelemetry SDK, which exports
 * the records still queued (boot/instrumentation.ts, `shutdownSDK`). Each
 * entry point sets it, so this module does not import boot/. `null` detaches
 * it.
 */
export function setTelemetryShutdown(
   shutdown: (() => Promise<void>) | null,
): void {
   shutdownTelemetry = shutdown ?? (async () => {});
}

/** When a throwing stuck probe was last logged; probes poll every few seconds. */
let lastStuckProbeFailureLoggedAt = 0;
const STUCK_PROBE_FAILURE_LOG_INTERVAL_MS = 60_000;

/** Ready, and not held unready by a stuck memory governor or an unreachable catalog. */
function isReady(): boolean {
   if (!ready) return false;
   if (!catalogReachable()) return false;
   try {
      return !memoryStuck();
   } catch (err) {
      // A broken probe must not take the pod out of rotation, but it must be
      // seen: logged with its code, at most once a minute.
      const now = Date.now();
      if (
         now - lastStuckProbeFailureLoggedAt >=
         STUCK_PROBE_FAILURE_LOG_INTERVAL_MS
      ) {
         lastStuckProbeFailureLoggedAt = now;
         logger.warn(
            "The memory governor's stuck probe failed; readiness ignores it",
            { code: errorCodeOf(err) },
         );
      }
      return true;
   }
}

/**
 * Publisher's own database, closed last on shutdown so the next process opens
 * a checkpointed store instead of replaying a write-ahead log. `timeoutMs`
 * bounds the wait (the close first lets a statement in flight finish).
 */
export interface StoreCloser {
   close(): Promise<void>;
   timeoutMs?: number;
}

/**
 * How long shutdown waits for the store to close before exiting without it.
 * Well inside a pod's termination grace period after the drain and the
 * graceful-close wait; a store left open is replayed from its log at the next
 * boot, as after a crash.
 */
export const STORE_CLOSE_TIMEOUT_MS = 10_000;

export function getOperationalState(): OperationalState {
   return operationalState;
}

export function markReady(): void {
   if (operationalState !== "draining") {
      operationalState = "serving";
      ready = true;
      logger.info("Service marked as ready");
   } else {
      logger.error("Service is already draining - cannot mark as ready");
   }
}

export function markNotReady(): void {
   ready = false;
   logger.info("Service marked as not ready - readiness probe will fail");
}

/**
 * On SIGTERM, SIGINT or (Windows) SIGBREAK: fail readiness and drain for `shutdownDrainDurationSeconds`
 * while still accepting requests, then let `drainingGuard` refuse new ones,
 * close both servers, wait `shutdownGracefulCloseTimeoutSeconds`, close the
 * store, close the logger and exit.
 */
export function registerSignalHandlers(
   server: Server | null,
   mcpServer: Server | null,
   shutdownDrainDurationSeconds: number = 0,
   shutdownGracefulCloseTimeoutSeconds: number = 0,
   /** Further listeners closed with the two above (the admin listener). */
   otherServers: Server[] = [],
   /** Publisher's own database, closed after everything that writes to it. */
   store?: StoreCloser,
): void {
   const shutdown = (exitCode = 0) =>
      drainAndShutdown(
         server,
         mcpServer,
         shutdownDrainDurationSeconds,
         shutdownGracefulCloseTimeoutSeconds,
         otherServers,
         store,
         exitCode,
      );
   // K8s sends SIGKILL after terminationGracePeriodSeconds if this has not exited.
   process.once("SIGTERM", async () => {
      logger.info("========== SIGTERM RECEIVED ==========");
      await shutdown();
   });
   // Ctrl+C (SIGINT, every platform) and Ctrl+Break (SIGBREAK, Windows only)
   // run the same shutdown. On Windows SIGTERM cannot be caught: a kill ends
   // the process at once, so these are the graceful stops there.
   const onInterrupt = interruptHandler({
      shutdown,
      exit: exitProcess,
      now: () => performance.now(),
   });
   process.on("SIGINT", () => onInterrupt("SIGINT"));
   if (process.platform === "win32") {
      process.on("SIGBREAK", () => onInterrupt("SIGBREAK"));
   }
}

/** The signals {@link interruptHandler} handles, and the number its forced exit adds to 128. */
const INTERRUPT_SIGNAL_NUMBERS = { SIGINT: 2, SIGBREAK: 21 } as const;
export type InterruptSignal = keyof typeof INTERRUPT_SIGNAL_NUMBERS;

/**
 * How soon after the first interrupt a second one is the same keypress
 * delivered again rather than a second keypress. A terminal sends Ctrl+C to
 * its whole foreground process group, and `npm run`, `npx` and `bun run`
 * each forward it to their child as well, so one Ctrl+C reaches the server
 * two or three times within a millisecond or two.
 */
export const REPEAT_INTERRUPT_WINDOW_MS = 500;

/**
 * What an interrupt (Ctrl+C, Ctrl+Break) does. The first begins the graceful
 * shutdown SIGTERM runs (joining one already under way), which then exits
 * by the interrupt itself ({@link exitProcess}): death by SIGINT on POSIX, as
 * before, and 128 + the signal's number on Windows, so a shell, wrapper or
 * service manager still reads it as interrupted. One that arrives
 * within {@link REPEAT_INTERRUPT_WINDOW_MS} of the first is the same keypress
 * and is ignored. A later one exits at once with the same code: no further drain, no
 * store close, and the next boot records the runs it left as interrupted.
 */
export function interruptHandler(deps: {
   /** The graceful shutdown, exiting with the code it is given. */
   shutdown: (exitCode: number) => Promise<void>;
   exit: (code: number) => void;
   /** A monotonic clock, in milliseconds. */
   now: () => number;
}): (signal: InterruptSignal) => void {
   let firstAt: number | undefined;
   return (signal) => {
      const at = deps.now();
      if (firstAt === undefined) {
         logger.info(`========== ${signal} RECEIVED ==========`);
         logger.info(
            "Shutting down gracefully; interrupt again to exit at once.",
         );
         void deps.shutdown(128 + INTERRUPT_SIGNAL_NUMBERS[signal]);
         // The window runs from when the shutdown's synchronous start (its
         // begin hooks) is done, so a slow start cannot turn the same
         // keypress, queued behind it, into a forced exit.
         firstAt = deps.now();
         return;
      }
      if (at - firstAt < REPEAT_INTERRUPT_WINDOW_MS) return;
      logger.warn(
         `${signal} received again: exiting at once, without finishing the shutdown.`,
      );
      deps.exit(128 + INTERRUPT_SIGNAL_NUMBERS[signal]);
   };
}

/**
 * What SIGTERM runs after logging it: fail readiness, drain for
 * `shutdownDrainDurationSeconds` while still accepting requests, then
 * {@link performGracefulShutdownAfterDrain}. The composition root's
 * `shutdown()` runs the same sequence.
 */
let shutdownInProgress: Promise<void> | undefined;

/** What runs the moment a shutdown begins; see {@link onShutdownBegin}. */
const shutdownBeginHooks = new Set<() => unknown>();

/**
 * What the begin hooks started that the shutdown waits for once its
 * listeners have closed, before anything they write to closes.
 */
const shutdownBeginWork: Promise<void>[] = [];

/**
 * Run `hook` the moment a shutdown begins, whatever began it (SIGTERM, the
 * composition root's `shutdown()`, a stuck memory governor's exit), before
 * the drain: for work that must not start once the process is going away,
 * such as a scheduled materialization fire, or that must stop before the
 * process does, such as a materialization run. A hook that returns a promise
 * is waited for once the listeners have closed and before the store closes,
 * so it must bound itself. A hook that throws or rejects is logged and the
 * shutdown goes on. Returns its unregister.
 */
export function onShutdownBegin(hook: () => unknown): () => void {
   shutdownBeginHooks.add(hook);
   return () => void shutdownBeginHooks.delete(hook);
}

export function drainAndShutdown(
   server: Server | null,
   mcpServer: Server | null,
   shutdownDrainDurationSeconds: number = 0,
   shutdownGracefulCloseTimeoutSeconds: number = 0,
   otherServers: Server[] = [],
   store?: StoreCloser,
   /** The code the process exits with: non-zero for a shutdown that is a failure (a stuck memory governor). */
   exitCode: number = 0,
): Promise<void> {
   // SIGTERM and the root's shutdown() can both arrive; the second joins the
   // first instead of closing the servers and the SDK again.
   shutdownInProgress ??= drainThenClose(
      server,
      mcpServer,
      shutdownDrainDurationSeconds,
      shutdownGracefulCloseTimeoutSeconds,
      otherServers,
      store,
      exitCode,
   );
   return shutdownInProgress;
}

async function drainThenClose(
   server: Server | null,
   mcpServer: Server | null,
   shutdownDrainDurationSeconds: number,
   shutdownGracefulCloseTimeoutSeconds: number,
   otherServers: Server[],
   store: StoreCloser | undefined,
   exitCode: number,
): Promise<void> {
   markNotReady();
   operationalState = "draining" as OperationalState;
   const hookFailed = (error: unknown): void => {
      logger.error("A shutdown-begin hook failed", {
         code: errorCodeOf(error),
      });
   };
   for (const hook of shutdownBeginHooks) {
      try {
         const work = hook();
         if (work instanceof Promise) {
            shutdownBeginWork.push(work.then(() => undefined, hookFailed));
         }
      } catch (error) {
         hookFailed(error);
      }
   }
   logger.info(
      `Service entering draining state for ${shutdownDrainDurationSeconds} seconds before closing servers...`,
   );

   await new Promise((resolve) =>
      setTimeout(() => {
         preGracefulShutdownCompleted = true;
         resolve(true);
      }, shutdownDrainDurationSeconds * 1000),
   );

   await performGracefulShutdownAfterDrain(
      server,
      mcpServer,
      shutdownGracefulCloseTimeoutSeconds,
      otherServers,
      store,
      exitCode,
   );
}

/**
 * The post-drain shutdown: close both servers, wait for what the begin hooks
 * started (the materialization runs a shutdown interrupts), close the OTel
 * SDK and the worker pool, wait the graceful-close window, write the access records still
 * waiting for their storage read, close the store, close the logger, exit.
 * Exported so tests can check the ordering without a SIGTERM, which would
 * leave module-level state "draining" for sibling specs.
 */
export async function performGracefulShutdownAfterDrain(
   server: Server | null,
   mcpServer: Server | null,
   shutdownGracefulCloseTimeoutSeconds: number,
   otherServers: Server[] = [],
   store?: StoreCloser,
   exitCode: number = 0,
): Promise<void> {
   const closeServer = (server: Server | null, name: string) =>
      new Promise<void>((resolve) => {
         if (server && server.listening) {
            server.close((err) => {
               if (err) {
                  logger.error(`${name} close error:`, err);
               } else {
                  logger.info(`${name} closed`);
               }
               resolve();
            });
         } else {
            resolve();
         }
      });

   await Promise.all([
      closeServer(server, "Main server"),
      closeServer(mcpServer, "MCP server"),
      ...otherServers.map((s) => closeServer(s, "Admin server")),
   ]);

   // What the begin hooks started, each bounded by its own wait: the
   // materialization runs the shutdown interrupted unwind and record their
   // status while the store, the worker pool and the logger are still open.
   await Promise.all(shutdownBeginWork);

   try {
      // No prune may run its DELETEs against the logs store while it closes.
      // Lazy-imported to keep the logs service out of this module's graph.
      const { stopRetention } = await import("../logs/builtin_environment");
      stopRetention();
   } catch (_error) {
      /* do nothing: stopping a timer never fails a shutdown */
   }

   try {
      // No build-plan retry may fire against an environment while the process
      // exits. Lazy-imported to keep the environment out of this module's graph.
      const { Environment } = await import("../environment/environment");
      Environment.cancelAllPlanRefreshes();
   } catch (_error) {
      /* do nothing: cancelling retries never fails a shutdown */
   }

   try {
      // No sync child outlives the server: its process group dies with it.
      // Lazy-imported to keep the transport out of this module's graph.
      const { killChildren } = await import("../ingest/child_transport");
      killChildren();
   } catch (_error) {
      /* do nothing: killing children never fails a shutdown */
   }

   try {
      // So a slow compile leaves no orphan workers. Lazy-imported to keep the
      // pool out of this module's import graph in tests.
      const { getPackageLoadPool } = await import(
         "../package/load/package_load_pool"
      );
      await getPackageLoadPool().shutdown();
      logger.info("Package-load worker pool shut down");
   } catch (_error) {
      /* do nothing */
   }

   if (shutdownGracefulCloseTimeoutSeconds > 0) {
      logger.info(
         `Waiting ${shutdownGracefulCloseTimeoutSeconds} seconds after server close before exit...`,
      );
      await new Promise((resolve) =>
         setTimeout(resolve, shutdownGracefulCloseTimeoutSeconds * 1000),
      );
   }

   try {
      // An access record still waiting for its storage read is written
      // before the logger closes. Each wait is bounded at 2 s. Lazy-imported
      // to keep the query service out of this module's graph.
      const { flushPendingAccessRecords } = await import(
         "../governance/access_record"
      );
      await flushPendingAccessRecords();
   } catch (_error) {
      /* do nothing: a record that cannot be written never fails a shutdown */
   }

   try {
      // After the access-record flush above: the SDK's shutdown exports the
      // event records still queued, to the logs store and a collector, so a
      // record written by that flush must reach it first.
      await shutdownTelemetry();
      logger.info("OpenTelemetry SDK shut down");
   } catch (_error) {
      /* do nothing */
   }

   // After everything that writes to it: a closed store is checkpointed, so
   // the next process (on a root that outlives this one) opens it without a
   // write-ahead log to replay.
   if (store) await closeStore(store);

   // Last, so logs from the wait window still reach a transport; a later
   // logger call would warn "Attempt to write logs with no transports".
   try {
      logger.close();
   } catch (_error) {
      /* do nothing */
   }

   exitProcess(exitCode);
}

/**
 * End the process with `code`. An interrupt's code on POSIX (130, SIGINT)
 * ends it by SIGINT itself, re-raised with the default action, as it ended
 * before Publisher caught the signal: a shell's cooperative exit and a
 * service manager (systemd counts death by SIGINT as a clean stop, exit 130
 * as a failure) read it as before. Windows has no such death, so it exits
 * with the code.
 */
export function exitProcess(code: number): void {
   if (
      code === 128 + INTERRUPT_SIGNAL_NUMBERS.SIGINT &&
      process.platform !== "win32"
   ) {
      process.removeAllListeners("SIGINT");
      process.kill(process.pid, "SIGINT");
      // Should the runtime survive its own SIGINT, the code still says so.
      clearTimeout(exitFallback);
      exitFallback = setTimeout(() => process.exit(code), 1000);
      return;
   }
   process.exit(code);
}

let exitFallback: ReturnType<typeof setTimeout> | undefined;

/** Cancel {@link exitProcess}'s fallback exit, for specs that stub `process.kill`. */
export function __cancelExitFallbackForTests(): void {
   assertTestSeam("__cancelExitFallbackForTests");
   clearTimeout(exitFallback);
   exitFallback = undefined;
}

/**
 * Resolves once every server has bound its port. A server that never binds
 * leaves it pending, which is right: such a server ends the process
 * (main_server.ts fatalListenError), and nothing armed on it should fire.
 */
export function whenListening(
   servers: readonly Pick<Server, "listening" | "once">[],
): Promise<void> {
   return Promise.all(
      servers.map((server) =>
         server.listening
            ? Promise.resolve()
            : new Promise<void>((resolve) =>
                 server.once("listening", () => resolve()),
              ),
      ),
   ).then(() => undefined);
}

/**
 * End a process the memory governor found stuck: through `shutdown`, the
 * graceful sequence, with a backstop that exits anyway should it hang. A
 * shutdown already under way (SIGTERM) is left to finish as it is.
 */
export function exitStuckProcess(
   code: number,
   gracefulCloseTimeoutSeconds: number,
   shutdown: () => Promise<void>,
   deps: {
      draining?: () => boolean;
      exit?: (code: number) => void;
      setTimer?: (fn: () => void, ms: number) => void;
      setExitCode?: (code: number) => void;
   } = {},
): void {
   const setExitCode =
      deps.setExitCode ??
      ((c: number) => {
         process.exitCode = c;
      });
   const draining = deps.draining ?? (() => operationalState === "draining");
   const exit = deps.exit ?? ((c: number) => process.exit(c));
   const setTimer =
      deps.setTimer ??
      ((fn: () => void, ms: number) => {
         setTimeout(fn, ms).unref?.();
      });
   if (draining()) {
      logger.warn(
         "PackageMemoryGovernor: stuck, but a shutdown is already under way; leaving it to finish.",
      );
      return;
   }
   // Should anything end the process before shutdown's own exit (the
   // backstop is unref'd), it still exits non-zero.
   setExitCode(code);
   // The graceful wait, the store's close bound, and the rest of shutdown.
   // Clamped to the largest delay a timer takes: past it, Node fires at 1 ms.
   setTimer(
      () => exit(code),
      Math.min(
         (gracefulCloseTimeoutSeconds + STUCK_EXIT_BACKSTOP_MARGIN_SECONDS) *
            1000,
         MAX_TIMER_DELAY_MS,
      ),
   );
   void shutdown();
}

/** The largest delay `setTimeout` honours (2^31 - 1 ms); a larger one fires at once. */
const MAX_TIMER_DELAY_MS = 2 ** 31 - 1;

/** How long past the graceful-close wait a stuck exit waits for shutdown before exiting anyway. */
const STUCK_EXIT_BACKSTOP_MARGIN_SECONDS = 60;

/**
 * Close the store within its bound. Never throws and never waits past the
 * bound: a shutdown that cannot close the store still exits, and the next
 * boot replays the log (counted there as an unclean previous close).
 */
async function closeStore(store: StoreCloser): Promise<void> {
   const timeoutMs = store.timeoutMs ?? STORE_CLOSE_TIMEOUT_MS;
   let timer: ReturnType<typeof setTimeout> | undefined;
   const timedOut = new Promise<"timeout">((resolve) => {
      timer = setTimeout(() => resolve("timeout"), timeoutMs);
   });
   try {
      const outcome = await Promise.race([
         store.close().then(() => "closed" as const),
         timedOut,
      ]);
      if (outcome === "closed") {
         logger.info("Publisher's own database closed");
      } else {
         logger.warn(
            "Publisher's own database did not close in time; exiting without it",
            { code: "store_close_timeout", timeoutMs },
         );
      }
   } catch (error) {
      // The error's class only, never its message, which can quote a value.
      logger.warn(
         "Publisher's own database could not be closed; exiting without it",
         {
            code: "store_close_failed",
            cause: error instanceof Error ? error.name : typeof error,
         },
      );
   } finally {
      clearTimeout(timer);
   }
}

/**
 * 503 for every request but health and metrics once draining has finished.
 * Must be registered before application routes.
 */
export function drainingGuard(
   req: Request,
   res: Response,
   next: NextFunction,
): void {
   if (
      operationalState === "draining" &&
      preGracefulShutdownCompleted &&
      !req.path.startsWith("/health") &&
      !req.path.startsWith("/metrics")
   ) {
      res.status(503).json({
         code: 503,
         reason: "SERVER_DRAINING" satisfies ErrorReason,
         // This copy is shutting down; another copy answers.
         retry: "other_replica" satisfies ErrorRetry,
         scope: "copy" satisfies ErrorScope,
         message: "Service is draining",
         details: "The service is shutting down and hence is not available.",
      });
      return;
   }
   next();
}

/** A `/status` `loadErrors` entry, as the strict readiness probe reports it. */
export type LoadProblem = NonNullable<
   components["schemas"]["ServerStatus"]["loadErrors"]
>[number];

/** A `/status` `unrecoverable` entry, as strict liveness reads it. */
export type UnrecoverableProblem = NonNullable<
   components["schemas"]["ServerStatus"]["unrecoverable"]
>[number];

/**
 * Why `/health/liveness` fails, or undefined while it answers 200: the lost
 * store always, and under `strict` any entry of the `unrecoverable` list
 * `/status` reports. The probe and the list read one list, so they cannot
 * disagree.
 */
export function livenessFailure(
   strict: boolean,
   unrecoverable: readonly UnrecoverableProblem[],
): ErrorReason | undefined {
   if (isStoreUnrecoverable()) return "STORE_UNRECOVERABLE";
   return strict && unrecoverable.length > 0
      ? "CONNECTION_UNRECOVERABLE"
      : undefined;
}

export interface HealthEndpointOptions {
   /**
    * The environments and packages that did not load, and the packages
    * serving a stale model: what `GET /health/readiness?strict=true` fails
    * on. A listener that loads no packages (the standalone admin server)
    * passes none, so strict readiness there is plain readiness.
    */
   loadProblems?: () => readonly LoadProblem[];
   /**
    * The connections held down until a restart, the list `/status` reports:
    * what `GET /health/liveness?strict=true` fails on. A listener that
    * serves no connections passes none.
    */
   unrecoverable?: () => readonly UnrecoverableProblem[];
   /**
    * The listener's tokens: with any set, strict readiness names what failed
    * only to a request that carries one. Defaults to `auth.bearerTokens`.
    */
   bearerTokens?: readonly string[];
}

export function registerHealthEndpoints(
   app: Express,
   options: HealthEndpointOptions = {},
): void {
   const bearerTokens = options.bearerTokens ?? configuredBearerTokens();
   const carriesToken = tokenCheck(bearerTokens);
   const mayReadNames = (req: Request) =>
      bearerTokens.length === 0 || carriesToken(req);
   // Always 200, even with a liveness fault: an orchestrator's startup probe reads this.
   app.get("/health", (_req: Request, res: Response) => {
      res.status(200).json({
         status: "UP",
         components: {
            livenessState: {
               status: isStoreUnrecoverable() ? "DOWN" : "UP",
            },
            readinessState: { status: isReady() ? "UP" : "DOWN" },
         },
         groups: ["livenessState", "readinessState"],
      });
   });

   // 503 when the process cannot recover; `?strict=true` also fails while a
   // connection cannot, which only a restart reopens. A reason code and
   // nothing more, as readiness argues below: probes are often reachable where
   // the API is not.
   app.get("/health/liveness", (req: Request, res: Response) => {
      const strict = parseBooleanParam(req.query.strict);
      if (!strict.ok) {
         res.status(400).json({
            message: invalidBooleanMessage(
               "strict",
               req.query.strict,
               "GET",
               "/health/liveness",
            ),
         });
         return;
      }
      const reason = livenessFailure(
         strict.value,
         strict.value ? (options.unrecoverable?.() ?? []) : [],
      );
      if (reason) {
         res.status(503).json({ status: "DOWN", reason });
         return;
      }
      res.status(200).json({ status: "UP" });
   });

   // `?strict=true` also fails (503) while any configured environment or
   // package failed to load, or a package serves a stale model after a failed
   // reload. Without it, the probe is 200 once the server is ready, whatever
   // loaded: one bad package must not take a pod out of rotation for its
   // healthy siblings. The body names each entry and nothing more: probes
   // are often reachable where the API is not, and a load error's message can
   // quote model source or a driver's text, so the causes stay on /status.
   // With listener tokens set, a request without a valid one (none, or a wrong
   // one: the probe itself refuses nobody) gets the 503 and no names, marked
   // `redacted` as the reduced /status body is.
   app.get("/health/readiness", (req: Request, res: Response) => {
      const strict = parseBooleanParam(req.query.strict);
      if (!strict.ok) {
         res.status(400).json({
            message: invalidBooleanMessage(
               "strict",
               req.query.strict,
               "GET",
               "/health/readiness",
            ),
         });
         return;
      }
      if (!ready) {
         res.status(503).json({ status: "DOWN" });
         return;
      }
      if (!catalogReachable()) {
         res.status(503).json({
            status: "DOWN",
            reason: "POSTGRES_STORE_UNREACHABLE",
            details:
               "The store's Postgres database (store.postgresUrl) cannot be reached; readiness passes again once it answers. The server log says why (store_unreachable).",
         });
         return;
      }
      // Stuck on memory it cannot release: out of rotation, and liveness
      // stays up so the process keeps its own exit as the last resort
      // (memory.stuckExitAfterMs). Plain readiness, not only strict.
      if (!isReady()) {
         res.status(503).json({
            status: "DOWN",
            reason: "MEMORY_STUCK",
            details:
               "The memory governor is back-pressured on native memory it cannot release; GET /metrics publisher_memory_* and the server log say more.",
         });
         return;
      }
      const problems = strict.value ? (options.loadProblems?.() ?? []) : [];
      if (problems.length > 0 && !mayReadNames(req)) {
         res.status(503).json({
            status: "DOWN",
            redacted: true,
            details:
               "Something failed to load or serves a stale model. Send a valid token to read which.",
         });
         return;
      }
      if (problems.length > 0) {
         res.status(503).json({
            status: "DOWN",
            loadErrors: problems.map((problem) => ({
               environment: problem.environment,
               ...(problem.package !== undefined
                  ? { package: problem.package }
                  : {}),
               stale: problem.stale === true,
            })),
            details:
               "GET /api/v0/status names the cause of each under loadErrors.",
         });
         return;
      }
      res.status(200).json({ status: "UP" });
   });
}
