// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   lazyCounter,
   lazyInstrument,
   publisherMeter,
   resetInstrumentsForTesting,
} from "./telemetry";
import { AsyncLocalStorage } from "node:async_hooks";
import type { NextFunction, Request, RequestHandler, Response } from "express";
import {
   E_TIMEOUT,
   Semaphore,
   type SemaphoreInterface,
   withTimeout,
} from "async-mutex";

import { getMaxConcurrentQueries, getQueryTimeoutMs } from "./config";
import { DEFAULT_QUERY_TIMEOUT_MS } from "./constants";
import { AdmissionRefusedError } from "./errors";
import { logger } from "./logger";
import { assertTestSeam } from "./test_seam";

/**
 * The pool `publisher_query_active_slots` reports: the one the composition root
 * designated with {@link meterQuerySlots}, so no other pool (a default one a
 * component built for itself) can take over the gauge. With none designated, as
 * in a spec, the pool that last took a slot.
 */
let designated: QuerySlots | null = null;
let lastUsed: QuerySlots | null = null;
function observe(pool: QuerySlots): void {
   lastUsed = pool;
}

/** Make `pool` the one `publisher_query_active_slots` reports. */
export function meterQuerySlots(pool: QuerySlots): void {
   designated = pool;
   queryConcurrencyGauges();
}

const queryConcurrencyRejections = lazyCounter(
   "publisher_query_concurrency_rejections_total",
   "Queries rejected with 503 because the per-pod PUBLISHER_QUERY_MAX_CONCURRENT cap was reached",
);

const loadRejections = lazyCounter(
   "publisher_load_rejections_total",
   "Admin table writes refused with 503 LOAD_BUSY or 409 LOAD_IN_PROGRESS, by what was busy",
);

/**
 * Counts a write refused with 503 `LOAD_BUSY` or 409 `LOAD_IN_PROGRESS`, by
 * what was busy: this pod's load slot (`slot`), the table's lock held by
 * another replica (`lock`), the lock's connection gone (`lost`), an earlier
 * write's catalog connection that would not end (`predecessor`), or a send of
 * the same `Idempotency-Key` still running past the wait (`in_progress`).
 */
export function countLoadRejection(
   cause: "slot" | "lock" | "lost" | "predecessor" | "in_progress",
): void {
   loadRejections().add(1, { cause });
}

const queryConcurrencyGauges = lazyInstrument(() => {
   const meter = publisherMeter();
   const activeSlots = meter.createObservableGauge(
      "publisher_query_active_slots",
      {
         description:
            "In-flight queries currently holding a per-pod concurrency slot",
      },
   );
   activeSlots.addCallback((observation) =>
      observation.observe((designated ?? lastUsed)?.active ?? 0),
   );
   // Exposed so dashboards can render utilization (`active / max`). Read per
   // scrape so an env-var change shows immediately.
   const maxSlots = meter.createObservableGauge("publisher_query_max_slots", {
      description:
         "Current effective PUBLISHER_QUERY_MAX_CONCURRENT (0 = disabled)",
   });
   maxSlots.addCallback((observation) => {
      try {
         observation.observe(getMaxConcurrentQueries());
      } catch {
         // A misconfigured env var fails the next request, not the scrape;
         // -1 makes it visible.
         observation.observe(-1);
      }
   });
   return [activeSlots, maxSlots];
});

/** Test-only: kept for component specs; drops every lazily created instrument. */
export function resetQueryConcurrencyTelemetryForTesting(): void {
   assertTestSeam("resetQueryConcurrencyTelemetryForTesting");
   designated = null;
   lastUsed = null;
   resetInstrumentsForTesting();
}

/**
 * Handle on an acquired concurrency slot. The caller MUST call `release()`
 * when the work is done; it is idempotent, so registering it on both
 * `finish` and `close` is safe.
 */
export interface QuerySlotHandle {
   release: () => void;
}

/**
 * How long a held driver call may keep its request's slot past the answer:
 * twice `query.timeoutMs` (twice the default with the timeout off), from
 * when the call started. A call still unsettled then (a dead TCP
 * connection, a database with no statement timeout) is let go, so it cannot
 * pin the pod at the cap or keep the memory governor from ever reading the
 * process as idle. Capped at the longest delay a timer keeps.
 */
export function slotHoldBoundMs(): number {
   const timeoutMs = getQueryTimeoutMs();
   return Math.min(
      2 * (timeoutMs > 0 ? timeoutMs : DEFAULT_QUERY_TIMEOUT_MS),
      MAX_TIMER_MS,
   );
}

/**
 * The longest delay `setTimeout` keeps: Node runs a longer one after 1 ms,
 * which would let a held slot go at once.
 */
const MAX_TIMER_MS = 2 ** 31 - 1;

/**
 * A gated request's hold on its slot and running count past its answer. A
 * driver call that cannot be cancelled (a `sqlSource` describe on most
 * warehouses, `manifestTemporaryTable`) is answered at the deadline or the
 * disconnect while the database keeps working; {@link holdQuerySlotUntil}
 * keeps the request's slot, and its count in {@link QuerySlots.running},
 * until that work settles or {@link slotHoldBoundMs} passes, so the cap and
 * the memory governor see it.
 */
class SlotLease {
   #pending = 0;
   readonly #deferred = new Set<() => void>();

   constructor(private readonly route: string) {}

   hold(work: Promise<unknown>, dialect?: string): void {
      this.#pending += 1;
      const startedAt = performance.now();
      let done = false;
      const settled = () => {
         if (done) return;
         done = true;
         clearTimeout(backstop);
         this.#pending -= 1;
         if (this.#pending > 0) return;
         const releases = [...this.#deferred];
         this.#deferred.clear();
         for (const release of releases) release();
      };
      const boundMs = slotHoldBoundMs();
      const backstop = setTimeout(() => {
         if (done) return;
         warnSlotLetGo(this.route, dialect, startedAt, boundMs);
         settled();
      }, boundMs);
      // Never hold up graceful shutdown for the backstop alone.
      backstop.unref?.();
      work.then(settled, settled);
   }

   /** `handle`, whose release waits for every held piece of work to settle. */
   wrap(handle: QuerySlotHandle): QuerySlotHandle {
      return {
         release: () => {
            if (this.#pending > 0) this.#deferred.add(handle.release);
            else handle.release();
         },
      };
   }
}

/** The warning logged when a held slot is let go at {@link slotHoldBoundMs}. */
function warnSlotLetGo(
   route: string,
   dialect: string | undefined,
   startedAt: number,
   boundMs: number,
): void {
   logger.warn(
      "Releasing a query slot whose database call has not settled: the statement may still be running in the database",
      {
         route,
         dialect: dialect ?? "unknown",
         elapsedMs: Math.round(performance.now() - startedAt),
         boundMs,
      },
   );
}

/**
 * `handle`, also released at twice the query's own timeout (`timeoutMs`, the
 * request's, else `query.timeoutMs`) if it is still held then, with the
 * warning a held request slot logs. For a caller that releases its slot when
 * its query settles (the query use case): a driver that ignores the abort
 * (MySQL, Trino, a dead connection) would otherwise keep the slot, and its
 * running count, for good. A query with no timeout (`0`) gets no bound, as it
 * may legitimately run that long. Release stays idempotent, so the caller's
 * own release after the bound does nothing.
 */
export function boundSlotHold(
   handle: QuerySlotHandle,
   route: string,
   timeoutMs: number = getQueryTimeoutMs(),
): QuerySlotHandle {
   if (!(timeoutMs > 0)) return handle;
   const startedAt = performance.now();
   const boundMs = Math.min(2 * timeoutMs, MAX_TIMER_MS);
   let released = false;
   const release = () => {
      if (released) return;
      released = true;
      clearTimeout(backstop);
      handle.release();
   };
   const backstop = setTimeout(() => {
      if (released) return;
      warnSlotLetGo(route, undefined, startedAt, boundMs);
      release();
   }, boundMs);
   // Never hold up graceful shutdown for the backstop alone.
   backstop.unref?.();
   return { release };
}

const slotLeases = new AsyncLocalStorage<SlotLease>();

/**
 * Keep the current gated request's query slot and running count held until
 * `work` settles, even once the request is answered (504 or 499) or its
 * client is gone, for at most {@link slotHoldBoundMs}. Called with the
 * driver call itself as soon as it starts, so a disconnect that releases the
 * slot first still waits for it. Outside a request behind
 * {@link QuerySlots.middleware}, it does nothing. `dialect` names the
 * connection in the warning a release at the bound logs.
 */
export function holdQuerySlotUntil(
   work: Promise<unknown>,
   dialect?: string,
): void {
   slotLeases.getStore()?.hold(work, dialect);
}

/** Marks the middleware a QuerySlots hands out, so a route table can tell a gated route. */
const QUERY_SLOT_MIDDLEWARE = Symbol("querySlotMiddleware");

/** Marks a handler {@link QuerySlots.guard} wrapped. */
const QUERY_SLOT_GUARD = Symbol("querySlotGuard");

/**
 * In-flight query slots. The composition root builds one pool per process and
 * hands it to every gated REST route, the MCP tools that take a slot, the
 * query use case and retrieval's value lookups, so the cap bounds aggregate
 * query load, not per-route load.
 */
/**
 * How long a query that began under memory back-pressure must run before it
 * counts in {@link QuerySlots.running}. An admission refusal answers in
 * milliseconds; work that proceeds (a compile, a `sqlSource` read) outlasts
 * this, and a shorter one finishes inside a graceful shutdown's server close.
 */
export const RUNNING_UNDER_PRESSURE_AFTER_MS = 1_000;

/** What QuerySlots reads the clock with; injectable for tests. */
export interface QuerySlotsClock {
   /** Monotonic ms. */
   now: () => number;
}

const realClock: QuerySlotsClock = { now: () => performance.now() };

export class QuerySlots {
   #active = 0;
   readonly #runs = new Set<{ startedAt: number; underPressure: boolean }>();
   /** The running count each gated response holds, for {@link guard}. */
   readonly #runOf = new WeakMap<Response, QuerySlotHandle>();
   #underPressure: () => boolean = () => false;

   constructor(private readonly clock: QuerySlotsClock = realClock) {}

   /** Slots currently held. */
   get active(): number {
      return this.#active;
   }

   /**
    * A query that begins while `underPressure` answers true counts in
    * {@link running} only once it has run {@link RUNNING_UNDER_PRESSURE_AFTER_MS}.
    * The composition root passes memory back-pressure: admission refuses a
    * query then, within milliseconds, so traffic a load balancer keeps
    * sending is not taken for work in flight, while a request that proceeds
    * (compile and `sqlSource` take no memory admission) still counts.
    */
   deferRunningWhile(underPressure: () => boolean): void {
      this.#underPressure = underPressure;
   }

   /**
    * Queries running now, counted under the cap and with the cap off (`0`)
    * alike: what the memory governor's stuck rule reads (see
    * {@link deferRunningWhile}).
    */
   get running(): number {
      return this.#runs.size - this.starting;
   }

   /**
    * Queries that began under back-pressure less than
    * {@link RUNNING_UNDER_PRESSURE_AFTER_MS} ago, which {@link running} leaves
    * out: most are being refused, but one may be work that proceeds. The
    * memory governor makes no stuck decision on a sample while any is.
    */
   get starting(): number {
      const now = this.clock.now();
      let starting = 0;
      for (const run of this.#runs) {
         if (
            run.underPressure &&
            now - run.startedAt < RUNNING_UNDER_PRESSURE_AFTER_MS
         ) {
            starting++;
         }
      }
      return starting;
   }

   /**
    * Synchronous slot acquisition shared by the HTTP middleware and MCP tools.
    * Throws {@link AdmissionRefusedError} (503) at the cap. `routeLabel` only
    * labels the rejection counter, so keep its cardinality bounded (route
    * patterns, fixed strings like `mcp:executeQuery`). Direct callers release
    * in their own try/finally.
    */
   tryAcquire(routeLabel: string): QuerySlotHandle {
      const { slot, run } = this.#acquire(routeLabel);
      return {
         release: () => {
            slot.release();
            run.release();
         },
      };
   }

   /**
    * A slot (none with the cap off) and the query's count in {@link running},
    * released apart: the middleware gives the slot back on a disconnect, but
    * counts the query as running until its handler ends the response.
    */
   #acquire(routeLabel: string): {
      slot: QuerySlotHandle;
      run: QuerySlotHandle;
   } {
      observe(this);
      // On every call so the gauges exist even on pods that never hit the cap.
      queryConcurrencyGauges();

      const limit = getMaxConcurrentQueries();
      if (limit <= 0) {
         // Opt-out: for deployments with an upstream concurrency bound. No
         // slot is held, but the query still counts as running.
         return { slot: { release: () => undefined }, run: this.#run() };
      }

      if (this.#active >= limit) {
         queryConcurrencyRejections().add(1, {
            "http.route": routeLabel,
            limit,
         });
         logger.warn(
            `Rejecting query: ${this.#active}/${limit} slots in use (PUBLISHER_QUERY_MAX_CONCURRENT).`,
            { route: routeLabel },
         );
         throw new AdmissionRefusedError(
            `Publisher pod is at its maximum concurrent query cap (${limit}). Retry after in-flight queries complete, or raise PUBLISHER_QUERY_MAX_CONCURRENT.`,
         );
      }

      this.#active += 1;
      let released = false;
      return {
         slot: {
            release: () => {
               if (released) return;
               released = true;
               this.#active = Math.max(0, this.#active - 1);
            },
         },
         run: this.#run(),
      };
   }

   /** Count one running query until its handle is released. */
   #run(): QuerySlotHandle {
      let underPressure: boolean;
      try {
         underPressure = this.#underPressure();
      } catch {
         underPressure = false; // Unknown counts at once: never idle on a guess.
      }
      const run = { startedAt: this.clock.now(), underPressure };
      this.#runs.add(run);
      return { release: () => void this.#runs.delete(run) };
   }

   /**
    * Express middleware bounding concurrently in-flight query requests per pod,
    * so a burst of expensive queries cannot land at once and stampede aggregate
    * memory. Complements the per-response row/byte caps, the memory governor,
    * and the query timeout.
    *
    * The timeout does not reach every slot holder: compile has no
    * `abortSignal` upstream, so there is nothing to cancel, and releasing its
    * slot early would let the pod run more work than it has slots. It is
    * bounded by the HTTP server timeout (`close` releases the slot); the MCP
    * compile tool releases in a `finally`, so a client that disconnects
    * mid-compile holds its slot until the compile finishes. The sqlSource
    * and sqlTemporaryTable routes answer at the query timeout or the
    * disconnect, but only DuckDB stops their statement; elsewhere it runs on,
    * and {@link holdQuerySlotUntil} keeps the slot and the running count held
    * until it settles.
    *
    * It does NOT queue: a queue hides load and inflates p99, while failing fast
    * hands the caller a 503 it can retry. Where several replicas sit behind a
    * load balancer, the retry can land on a less-loaded one; a standalone
    * server has only itself, so its caller retries once in-flight queries
    * complete. A response the handler never ends, and that never emits
    * `finish`/`close`, leaks its slot until restart.
    */
   readonly middleware: RequestHandler = Object.assign(
      (req: Request, res: Response, next: NextFunction): void => {
         let acquired: { slot: QuerySlotHandle; run: QuerySlotHandle };
         try {
            // The registered route pattern, not the concrete URL, keeps label
            // cardinality bounded.
            acquired = this.#acquire(req.route?.path ?? req.path);
         } catch (error) {
            next(error);
            return;
         }
         // Every release below waits for database work the handler started
         // and could not cancel (holdQuerySlotUntil).
         const lease = new SlotLease(req.route?.path ?? req.path);
         const handle = lease.wrap(acquired.slot);
         const run = lease.wrap(acquired.run);
         // `close` fires on client disconnect (and sometimes after `finish`);
         // the release is idempotent. A disconnect gives the slot back but not
         // the running count: a handler with no abort signal (compile,
         // sqlSource) is still working, and the memory governor must not read
         // the process as idle until it ends the response or, through
         // {@link guard}, settles: a handler that returns without ending a
         // response its client abandoned is still released.
         this.#runOf.set(res, run);
         res.on("finish", handle.release);
         res.on("finish", run.release);
         res.on("close", handle.release);
         // Bun 1.3.13 emits neither event on a response whose client went away
         // mid-request: not at the disconnect, and not when the handler later
         // writes its answer to the dead socket, which still reads as open.
         // Released only on those, every abandoned query kept its slot until
         // restart. `end()` is the call the handler makes on every runtime once
         // its work is done, so the slot goes back there too, before the bytes
         // are flushed.
         const end = res.end;
         res.end = function (this: Response, ...args: unknown[]) {
            handle.release();
            run.release();
            return (end as (...a: unknown[]) => Response).apply(this, args);
         } as Response["end"];
         slotLeases.run(lease, next);
      },
      { [QUERY_SLOT_MIDDLEWARE]: true },
   );

   /**
    * The handler of a route behind {@link middleware}, wrapped so the
    * query's running count is released once the handler settles, however it
    * settles. A handler that returns without ending the response (a client
    * gone, an early return) would otherwise hold the count up for good, and
    * the memory governor would never act. Every gated route wraps its handler
    * (a spec over the route table checks it).
    */
   guard(handler: RequestHandler): RequestHandler {
      return Object.assign(
         async (req: Request, res: Response, next: NextFunction) => {
            try {
               await handler(req, res, next);
            } catch (error) {
               // As Express does for a handler that throws, not an unhandled
               // rejection.
               next(error);
            } finally {
               this.#runOf.get(res)?.release();
            }
         },
         { [QUERY_SLOT_GUARD]: true },
      );
   }
}

/** How long a heavy admin write waits for a slot before it is refused. */
const LOAD_SLOT_WAIT_MILLIS = 60_000;

/**
 * A fixed-capacity pool for the heavy admin writes (a DuckDB session each, sized
 * to the pod's memory and spill budget), independent of the query cap. A write
 * waits up to `waitMillis` for a slot, in arrival order, then is refused:
 * its caller answers 503 `LOAD_BUSY`, so a retry can land on another replica.
 */
export class LoadSlots {
   readonly #semaphore: Semaphore;
   readonly #bounded: SemaphoreInterface;

   constructor(
      readonly capacity: number,
      readonly waitMillis = LOAD_SLOT_WAIT_MILLIS,
   ) {
      this.#semaphore = new Semaphore(capacity);
      this.#bounded = withTimeout(this.#semaphore, waitMillis);
   }

   /** Slots currently held. */
   get active(): number {
      return this.capacity - this.#semaphore.getValue();
   }

   /** A handle to release when the write is done, or undefined when no slot freed within the wait. */
   async acquire(): Promise<QuerySlotHandle | undefined> {
      let release: () => void;
      try {
         [, release] = await this.#bounded.acquire();
      } catch (error) {
         if (error === E_TIMEOUT) return undefined;
         throw error;
      }
      let released = false;
      return {
         release: () => {
            if (released) return;
            released = true;
            release();
         },
      };
   }
}

/** Whether `handle` is a QuerySlots middleware, i.e. the route is admission-controlled. */
export function isQuerySlotMiddleware(handle: unknown): boolean {
   return (
      typeof handle === "function" &&
      (handle as unknown as Record<symbol, unknown>)[QUERY_SLOT_MIDDLEWARE] ===
         true
   );
}

/** Whether `handle` is a handler {@link QuerySlots.guard} wrapped. */
export function isQuerySlotGuard(handle: unknown): boolean {
   return (
      typeof handle === "function" &&
      (handle as unknown as Record<symbol, unknown>)[QUERY_SLOT_GUARD] === true
   );
}
