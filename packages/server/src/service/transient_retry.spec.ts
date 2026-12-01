// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import {
   setTransientRetryPolicyForTesting,
   transientRetryDelayMs,
   transientRetryPolicy,
   TransientRetries,
} from "./transient_retry";

const settle = (ms: number) =>
   new Promise((resolve) => setTimeout(resolve, ms));

describe("TransientRetries", () => {
   afterEach(() => setTransientRetryPolicyForTesting(undefined));

   it("retries until the window has passed, then is exhausted, with the last error", async () => {
      setTransientRetryPolicyForTesting({
         firstDelayMs: 10,
         maxDelayMs: 20,
         windowMs: 120,
      });
      const retries = new TransientRetries((m) => m.replace("pw", "***"));
      let runs = 0;
      const fail = () =>
         retries.failed("k", new Error("refused pw"), () => {
            runs++;
            fail();
         });
      const first = fail();
      expect(first).toMatchObject({ attempts: 1, exhausted: false });
      expect(retries.pending("k")).toBe(true);
      expect(retries.exhausted()).toEqual([]);
      await settle(400);
      expect(runs).toBeGreaterThanOrEqual(2);
      expect(retries.pending("k")).toBe(false);
      const [[key, failure]] = retries.exhausted();
      expect(key).toBe("k");
      expect(failure).toMatchObject({
         attempts: runs + 1,
         exhausted: true,
         lastError: "refused ***",
      });
   });

   it("in production keeps retrying for at least 5 minutes, at most 60 s apart, then gives up", () => {
      const policy = transientRetryPolicy();
      expect(policy.windowMs).toBeGreaterThanOrEqual(5 * 60_000);
      expect(policy.maxDelayMs).toBeLessThanOrEqual(60_000);
      // Drive the production policy on a clock that jumps to each retry.
      let now = 0;
      setTransientRetryPolicyForTesting({ now: () => now });
      const retries = new TransientRetries((m) => m);
      let failure = retries.failed("k", new Error("x"), () => {});
      while (!failure.exhausted) {
         const delay = transientRetryDelayMs(failure.attempts);
         expect(delay).toBeLessThanOrEqual(60_000);
         now += delay;
         failure = retries.failed("k", new Error("x"), () => {});
      }
      retries.close();
      expect(now).toBeGreaterThanOrEqual(5 * 60_000);
      // Not much past it: the last wait is at most one 60 s step.
      expect(now).toBeLessThan(5 * 60_000 + 60_000);
   });

   it("forgets a key that succeeded, and stops its retry", async () => {
      setTransientRetryPolicyForTesting({ firstDelayMs: 10, maxDelayMs: 20 });
      const retries = new TransientRetries((m) => m);
      let runs = 0;
      retries.failed("k", new Error("x"), () => runs++);
      retries.succeeded("k");
      await settle(60);
      expect(runs).toBe(0);
      expect(retries.get("k")).toBeUndefined();
   });

   it("arms nothing once closed", async () => {
      setTransientRetryPolicyForTesting({ firstDelayMs: 10, maxDelayMs: 20 });
      const retries = new TransientRetries((m) => m);
      let runs = 0;
      retries.failed("a", new Error("x"), () => runs++);
      retries.close();
      retries.failed("b", new Error("x"), () => runs++);
      await settle(60);
      expect(runs).toBe(0);
      expect(retries.pending("b")).toBe(false);
   });

   it("waits longer after each failure, up to the ceiling, with jitter", () => {
      setTransientRetryPolicyForTesting({
         firstDelayMs: 1_000,
         maxDelayMs: 4_000,
      });
      for (const [attempt, ceiling] of [
         [1, 1_000],
         [2, 2_000],
         [3, 4_000],
         [9, 4_000],
      ]) {
         const delay = transientRetryDelayMs(attempt);
         expect(delay).toBeGreaterThanOrEqual(ceiling / 2);
         expect(delay).toBeLessThanOrEqual(ceiling);
      }
   });
});
