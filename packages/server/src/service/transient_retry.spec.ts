// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
   setTransientRetryPolicyForTesting,
   transientRetryDelayMs,
   TransientRetries,
} from "./transient_retry";

const settle = (ms: number) =>
   new Promise((resolve) => setTimeout(resolve, ms));

describe("TransientRetries", () => {
   beforeEach(() =>
      setTransientRetryPolicyForTesting({
         firstDelayMs: 10,
         maxDelayMs: 20,
         maxAttempts: 3,
      }),
   );
   afterEach(() => setTransientRetryPolicyForTesting(undefined));

   it("retries below the cap, and is exhausted at it, with the last error", async () => {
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
      await settle(200);
      expect(runs).toBe(2);
      expect(retries.pending("k")).toBe(false);
      expect(retries.exhausted()).toEqual([
         [
            "k",
            expect.objectContaining({
               attempts: 3,
               exhausted: true,
               lastError: "refused ***",
            }),
         ],
      ]);
   });

   it("forgets a key that succeeded, and stops its retry", async () => {
      const retries = new TransientRetries((m) => m);
      let runs = 0;
      retries.failed("k", new Error("x"), () => runs++);
      retries.succeeded("k");
      await settle(60);
      expect(runs).toBe(0);
      expect(retries.get("k")).toBeUndefined();
   });

   it("arms nothing once closed", async () => {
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
