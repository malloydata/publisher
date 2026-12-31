// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { EventEmitter } from "events";
import type { NextFunction, Request, Response } from "express";

import { ServiceUnavailableError } from "../../errors";
import { logger } from "../../logger";
import {
   LoadSlots,
   meterQuerySlots,
   QuerySlots,
   resetQueryConcurrencyTelemetryForTesting,
   slotHoldBoundMs,
} from "./query_concurrency";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../test_helpers/metrics_harness";
import { raceStatementAbort } from "../connections/statement_cancel";
import { installSettings } from "../../test_helpers/settings_env";

/** The pool under test; each case starts from a fresh one. */
let slots = new QuerySlots();

/** Puts back the settings the current case installed. */
let restoreSettings: (() => void) | undefined;

/**
 * Make `cap` the PUBLISHER_MAX_CONCURRENT_QUERIES of the current settings (or
 * the default, given none), replacing whatever this case installed before.
 */
function setCap(cap?: string): void {
   restoreSettings?.();
   restoreSettings = installSettings({
      env: cap === undefined ? {} : { PUBLISHER_MAX_CONCURRENT_QUERIES: cap },
   }).restore;
}

function restoreCap(): void {
   restoreSettings?.();
   restoreSettings = undefined;
}

function makeReq(path = "/api/v0/test"): Request {
   return { path } as unknown as Request;
}

/**
 * Minimal Response stub: just needs `on` to capture the release
 * listeners, `emit` for tests to fire them, and an `end` for the
 * middleware to wrap. Wraps an EventEmitter so the on/emit semantics
 * match real Express responses (multiple listeners, listener order,
 * etc.). `end` emits nothing, as on a runtime that never reports the
 * response finishing.
 */
function makeRes(): Response & {
   fireFinish: () => void;
   fireClose: () => void;
} {
   const ee = new EventEmitter();
   const res = ee as unknown as Response & {
      fireFinish: () => void;
      fireClose: () => void;
   };
   res.fireFinish = (): void => {
      ee.emit("finish");
   };
   res.fireClose = (): void => {
      ee.emit("close");
   };
   res.end = (() => res) as unknown as typeof res.end;
   return res;
}

function callMiddleware(
   req: Request,
   res: Response,
): { next: NextFunction; error: { value: unknown } } {
   const errorBox: { value: unknown } = { value: undefined };
   const next: NextFunction = (err) => {
      errorBox.value = err;
   };
   slots.middleware(req, res, next);
   return { next, error: errorBox };
}

describe("QuerySlots.middleware", () => {
   beforeEach(() => {
      // Every test starts from an empty pool.
      slots = new QuerySlots();
      setCap();
   });
   afterEach(() => {
      restoreCap();
      slots = new QuerySlots();
   });

   it("passes through when the limit is 0 (opt-out)", () => {
      setCap("0");
      const res = makeRes();
      const { error } = callMiddleware(makeReq(), res);
      expect(error.value).toBeUndefined();
      // Crucially: the counter stays at zero so opt-out really is
      // opt-out — not "still tracks, just never rejects".
      expect(slots.active).toBe(0);
   });

   it("keeps counting a query as running after its client disconnects, until the handler ends the response", () => {
      setCap("2");
      const res = makeRes();
      callMiddleware(makeReq(), res);
      res.fireClose();
      // The slot is back; the handler is still working.
      expect([slots.active, slots.running]).toEqual([0, 1]);
      res.end();
      expect([slots.active, slots.running]).toEqual([0, 0]);
   });

   it("releases the running count when a guarded handler settles without ending the response", async () => {
      setCap("2");
      const res = makeRes();
      let handlerDone!: () => void;
      const done = new Promise<void>((resolve) => (handlerDone = resolve));
      const guarded = slots.guard(async () => {
         await done;
         // Returns without ending the response, as after a client went away.
      });
      callMiddleware(makeReq(), res);
      res.fireClose();
      const settled = guarded(makeReq(), res, () => undefined);
      expect(slots.running).toBe(1);
      handlerDone();
      await settled;
      expect(slots.running).toBe(0);
   });

   it("passes a guarded handler's failure to next, and still releases", async () => {
      setCap("2");
      const res = makeRes();
      callMiddleware(makeReq(), res);
      let passed: unknown;
      await slots.guard(async () => {
         throw new Error("boom");
      })(makeReq(), res, (err?: unknown) => {
         passed = err;
      });
      expect((passed as Error).message).toBe("boom");
      expect(slots.running).toBe(0);
   });

   describe("database work answered before it settles", () => {
      /**
       * A gated request whose handler races a driver call that ignores its
       * signal (a `sqlSource` describe off DuckDB), as the controllers do.
       * Answers what the handler answered and how to settle the call.
       */
      function raceUncancellable(res: Response): {
         controller: AbortController;
         answered: Promise<unknown>;
         settle: (ok: boolean) => void;
      } {
         const controller = new AbortController();
         let settle!: (ok: boolean) => void;
         const call = new Promise<string>((resolve, reject) => {
            settle = (ok) => (ok ? resolve("rows") : reject(new Error("db")));
         });
         let answered!: Promise<unknown>;
         slots.middleware(makeReq(), res, () => {
            answered = Promise.resolve(
               slots.guard(async (_req, response) => {
                  try {
                     await raceStatementAbort(controller.signal, () => call);
                  } finally {
                     response.end();
                  }
               })(makeReq(), res, () => undefined),
            ).then(() => "done");
         });
         return { controller, answered, settle };
      }

      it("keeps the slot and the running count held after a disconnect answers, until the call settles", async () => {
         setCap("1");
         const res = makeRes();
         const { controller, answered, settle } = raceUncancellable(res);
         controller.abort(new Error("client gone"));
         res.fireClose();
         await answered;
         // Answered, and the client gone, but the database is still working.
         expect([slots.active, slots.running]).toEqual([1, 1]);
         // So the cap still counts it.
         expect(
            callMiddleware(makeReq(), makeRes()).error.value,
         ).toBeInstanceOf(ServiceUnavailableError);
         settle(true);
         await Bun.sleep(0);
         expect([slots.active, slots.running]).toEqual([0, 0]);
      });

      it("releases once a held call fails, with the cap off too", async () => {
         setCap("0");
         const res = makeRes();
         const { controller, answered, settle } = raceUncancellable(res);
         controller.abort(new Error("query timeout"));
         await answered;
         res.fireFinish();
         res.fireClose();
         expect([slots.active, slots.running]).toEqual([0, 1]);
         settle(false);
         await Bun.sleep(0);
         expect([slots.active, slots.running]).toEqual([0, 0]);
      });

      it("releases at the answer when the call settled first", async () => {
         setCap("1");
         const res = makeRes();
         const { answered, settle } = raceUncancellable(res);
         settle(true);
         await answered;
         expect([slots.active, slots.running]).toEqual([0, 0]);
      });

      it("lets a call that never settles go at twice the query timeout, and warns", async () => {
         restoreCap();
         restoreSettings = installSettings({
            env: {
               PUBLISHER_QUERY_MAX_CONCURRENT: "1",
               PUBLISHER_QUERY_TIMEOUT_MS: "20",
            },
         }).restore;
         expect(slotHoldBoundMs()).toBe(40);
         const warn = spyOn(logger, "warn");
         try {
            const res = makeRes();
            const controller = new AbortController();
            let answered!: Promise<unknown>;
            slots.middleware(makeReq(), res, () => {
               answered = Promise.resolve(
                  slots.guard(async (_req, response) => {
                     try {
                        await raceStatementAbort(
                           controller.signal,
                           () => new Promise(() => {}),
                           "postgres",
                        );
                     } finally {
                        response.end();
                     }
                  })(makeReq(), res, () => undefined),
               );
            });
            controller.abort(new Error("client gone"));
            res.fireClose();
            await answered;
            expect([slots.active, slots.running]).toEqual([1, 1]);
            await Bun.sleep(100);
            expect([slots.active, slots.running]).toEqual([0, 0]);
            const released = (warn.mock.calls as unknown as unknown[][]).find(
               ([msg]) => String(msg).includes("has not settled"),
            );
            expect(released?.[1]).toMatchObject({
               route: "/api/v0/test",
               dialect: "postgres",
               boundMs: 40,
            });
         } finally {
            warn.mockRestore();
         }
      });

      it("caps the hold at the longest delay a timer keeps, so a large query timeout cannot let it go at once", async () => {
         restoreCap();
         restoreSettings = installSettings({
            env: {
               PUBLISHER_QUERY_MAX_CONCURRENT: "1",
               PUBLISHER_QUERY_TIMEOUT_MS: String(2 ** 30),
            },
         }).restore;
         expect(slotHoldBoundMs()).toBe(2 ** 31 - 1);
         const res = makeRes();
         const controller = new AbortController();
         let answered!: Promise<unknown>;
         slots.middleware(makeReq(), res, () => {
            answered = Promise.resolve(
               slots.guard(async (_req, response) => {
                  try {
                     await raceStatementAbort(
                        controller.signal,
                        () => new Promise(() => {}),
                     );
                  } finally {
                     response.end();
                  }
               })(makeReq(), res, () => undefined),
            );
         });
         controller.abort(new Error("client gone"));
         res.fireClose();
         await answered;
         await Bun.sleep(20);
         // An overflowing delay would have fired after 1 ms.
         expect([slots.active, slots.running]).toEqual([1, 1]);
      });

      it("never starts a call whose request disconnected before it began, so nothing runs on unheld", async () => {
         setCap("1");
         const res = makeRes();
         const controller = new AbortController();
         let started = false;
         let answered!: Promise<unknown>;
         slots.middleware(makeReq(), res, () => {
            answered = Promise.resolve(
               slots.guard(async (_req, response) => {
                  try {
                     // The client goes while the connection is looked up.
                     await Bun.sleep(0);
                     await raceStatementAbort(controller.signal, () => {
                        started = true;
                        return new Promise(() => {});
                     });
                  } catch {
                     // answered with the abort
                  } finally {
                     response.end();
                  }
               })(makeReq(), res, () => undefined),
            );
         });
         controller.abort(new Error("client gone"));
         res.fireClose();
         await answered;
         expect(started).toBe(false);
         expect([slots.active, slots.running]).toEqual([0, 0]);
      });

      it("holds nothing outside a gated request", async () => {
         const controller = new AbortController();
         controller.abort(new Error("gone"));
         await expect(
            raceStatementAbort(controller.signal, () => new Promise(() => {})),
         ).rejects.toThrow("gone");
         expect([slots.active, slots.running]).toEqual([0, 0]);
      });
   });

   it("counts running queries with the cap on and off, for the memory governor", () => {
      setCap("0");
      const uncapped = makeRes();
      callMiddleware(makeReq(), uncapped);
      expect([slots.active, slots.running]).toEqual([0, 1]);
      setCap("2");
      const capped = makeRes();
      callMiddleware(makeReq(), capped);
      expect([slots.active, slots.running]).toEqual([1, 2]);
      capped.fireFinish();
      capped.fireClose();
      expect([slots.active, slots.running]).toEqual([0, 1]);
      uncapped.fireFinish();
      uncapped.fireClose();
      expect([slots.active, slots.running]).toEqual([0, 0]);
   });

   it("admits the first request under the cap and increments the gauge", () => {
      setCap("2");
      const { error } = callMiddleware(makeReq(), makeRes());
      expect(error.value).toBeUndefined();
      expect(slots.active).toBe(1);
   });

   it("rejects the (cap+1)-th in-flight request with ServiceUnavailableError", () => {
      setCap("2");
      callMiddleware(makeReq(), makeRes());
      callMiddleware(makeReq(), makeRes());
      // Two in flight; the third must be turned away.
      const { error } = callMiddleware(makeReq(), makeRes());
      expect(error.value).toBeInstanceOf(ServiceUnavailableError);
      expect((error.value as Error).message).toContain(
         "PUBLISHER_QUERY_MAX_CONCURRENT",
      );
      // Gauge is unchanged by the rejection (we never claimed the
      // slot), so subsequent legitimate completions don't go
      // negative.
      expect(slots.active).toBe(2);
   });

   it("decrements on response 'finish' (normal completion)", () => {
      setCap("2");
      const res = makeRes();
      callMiddleware(makeReq(), res);
      expect(slots.active).toBe(1);
      res.fireFinish();
      expect(slots.active).toBe(0);
   });

   it("decrements on response 'close' (client disconnect)", () => {
      // A client tearing down the socket before the response
      // finishes is the failure case that, without 'close'
      // handling, would leak slots until the process restart.
      setCap("2");
      const res = makeRes();
      callMiddleware(makeReq(), res);
      res.fireClose();
      expect(slots.active).toBe(0);
   });

   it("decrements only once even when both 'finish' and 'close' fire", () => {
      // Express + Node fire both events in some versions when a
      // long-poll response wraps up just as the client disconnects.
      // The release must be idempotent or the counter goes negative
      // and we hand out one extra slot than the operator configured.
      setCap("1");
      const res = makeRes();
      callMiddleware(makeReq(), res);
      res.fireFinish();
      res.fireClose();
      expect(slots.active).toBe(0);

      // A second request after the double-fire must still be
      // admitted (proving the counter didn't underflow into a
      // permanently-rejecting state).
      const second = makeRes();
      const { error } = callMiddleware(makeReq(), second);
      expect(error.value).toBeUndefined();
      expect(slots.active).toBe(1);
   });

   it("decrements when the handler ends the response, even if neither 'finish' nor 'close' follows", () => {
      // Bun 1.3.13 emits neither event on a response whose client went
      // away mid-request -- not at the disconnect, and not when the
      // handler later writes its answer to the dead socket. `end()` is
      // the call every handler makes on every runtime once its work is
      // done, so it is what must give the slot back.
      setCap("1");
      const res = makeRes();
      callMiddleware(makeReq(), res);
      res.end();
      expect(slots.active).toBe(0);

      // On a runtime that does report the finish, the events that follow
      // the `end()` must not release a second time.
      res.fireFinish();
      res.fireClose();
      const second = callMiddleware(makeReq(), makeRes());
      expect(second.error.value).toBeUndefined();
      expect(slots.active).toBe(1);
   });

   it("re-admits after an in-flight request completes (gauge rolls forward)", () => {
      setCap("1");
      const firstRes = makeRes();
      callMiddleware(makeReq(), firstRes);
      // Second request is over the cap and rejected.
      const second = callMiddleware(makeReq(), makeRes());
      expect(second.error.value).toBeInstanceOf(ServiceUnavailableError);

      // First request finishes; the next call should now be
      // admitted — proving the cap is not a one-shot fuse.
      firstRes.fireFinish();
      const third = callMiddleware(makeReq(), makeRes());
      expect(third.error.value).toBeUndefined();
      expect(slots.active).toBe(1);
   });

   it("reads the cap from the current settings on every call, not once at module load", () => {
      // The middleware must respect the cap the current settings hold
      // on the next request, not cache the value it first saw: a
      // settings change (here, a re-install) applies without
      // rebuilding the middleware.
      setCap("1");
      callMiddleware(makeReq(), makeRes());
      // At the cap.
      const denied = callMiddleware(makeReq(), makeRes());
      expect(denied.error.value).toBeInstanceOf(ServiceUnavailableError);

      // The cap is raised; the next request is admitted.
      setCap("3");
      const admitted = callMiddleware(makeReq(), makeRes());
      expect(admitted.error.value).toBeUndefined();
      expect(slots.active).toBe(2);
   });

   describe("telemetry", () => {
      let harness: MetricsHarness;
      beforeEach(async () => {
         harness = await startMetricsHarness();
         slots = new QuerySlots();
         resetQueryConcurrencyTelemetryForTesting();
      });
      afterEach(async () => {
         restoreCap();
         slots = new QuerySlots();
         resetQueryConcurrencyTelemetryForTesting();
         await harness.shutdown();
      });

      it("reports the designated pool, not another pool that took a slot", async () => {
         setCap("5");
         const main = new QuerySlots();
         meterQuerySlots(main);
         main.tryAcquire("main");
         main.tryAcquire("main");
         new QuerySlots().tryAcquire("stray");
         expect(
            await harness.collectGauge("publisher_query_active_slots"),
         ).toBe(2);
      });

      it("publisher_query_concurrency_rejections_total ticks on each 503", async () => {
         setCap("1");
         callMiddleware(makeReq("/api/v0/test"), makeRes());
         // At the cap; this one must be rejected.
         const denied = callMiddleware(makeReq("/api/v0/test"), makeRes());
         expect(denied.error.value).toBeInstanceOf(ServiceUnavailableError);
         expect(
            await harness.collectCounter(
               "publisher_query_concurrency_rejections_total",
            ),
         ).toBe(1);
      });

      it("publisher_query_active_slots gauge reflects the live in-flight count", async () => {
         setCap("5");
         callMiddleware(makeReq(), makeRes());
         callMiddleware(makeReq(), makeRes());
         // The middleware's lazy telemetry init runs on every
         // request, so by now the gauge callback should be
         // attached and the next scrape reads 2.
         expect(
            await harness.collectGauge("publisher_query_active_slots"),
         ).toBe(2);
      });

      it("publisher_query_active_slots gauge follows releases (decrements on res.finish)", async () => {
         setCap("5");
         const res = makeRes();
         callMiddleware(makeReq(), res);
         expect(
            await harness.collectGauge("publisher_query_active_slots"),
         ).toBe(1);
         res.fireFinish();
         // A scrape after release must reflect the new value;
         // otherwise an operator can't tell "leaking slot" from
         // "real load".
         expect(
            await harness.collectGauge("publisher_query_active_slots"),
         ).toBe(0);
      });

      it("publisher_query_max_slots gauge reports the current cap", async () => {
         setCap("17");
         callMiddleware(makeReq(), makeRes());
         expect(await harness.collectGauge("publisher_query_max_slots")).toBe(
            17,
         );
      });

      it("publisher_query_max_slots gauge reports 0 when concurrency is opted out", async () => {
         setCap("0");
         callMiddleware(makeReq(), makeRes());
         expect(await harness.collectGauge("publisher_query_max_slots")).toBe(
            0,
         );
      });
   });
});

describe("LoadSlots", () => {
   it("hands out its capacity, and the next acquire waits for a release", async () => {
      const pool = new LoadSlots(1, 1_000);
      const first = (await pool.acquire())!;
      expect(first).toBeDefined();
      expect(pool.active).toBe(1);
      let ran = false;
      const second = pool.acquire().then((slot) => {
         ran = true;
         return slot;
      });
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(ran).toBe(false);
      first.release();
      const waited = (await second)!;
      expect(ran).toBe(true);
      expect(pool.active).toBe(1);
      waited.release();
      expect(pool.active).toBe(0);
   });

   it("serves a larger pool's capacity at once", async () => {
      const pool = new LoadSlots(2, 1_000);
      const slots = [await pool.acquire(), await pool.acquire()];
      expect(slots.every((slot) => slot !== undefined)).toBe(true);
      expect(pool.active).toBe(2);
   });

   it("answers undefined once no slot frees within its wait, and a later release is not lost", async () => {
      const pool = new LoadSlots(1, 30);
      const first = (await pool.acquire())!;
      expect(await pool.acquire()).toBeUndefined();
      first.release();
      // The abandoned waiter takes the slot and hands it back at once.
      await new Promise((resolve) => setImmediate(resolve));
      expect(pool.active).toBe(0);
      const next = await pool.acquire();
      expect(next).toBeDefined();
      expect(pool.active).toBe(1);
      next!.release();
      expect(pool.active).toBe(0);
   });

   it("frees the slot on release, once however often release is called", async () => {
      const pool = new LoadSlots(1, 30);
      const first = (await pool.acquire())!;
      first.release();
      first.release();
      expect(pool.active).toBe(0);
      const second = await pool.acquire();
      expect(second).toBeDefined();
      first.release();
      expect(pool.active).toBe(1);
   });
});
