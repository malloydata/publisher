// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";

import { QueryCancelledError, QueryTimeoutError } from "../../errors";
import {
   PUBLISHER_QUERY_TIMEOUT_REASON,
   runWithQueryTimeout,
} from "./query_timeout";
import { noteQueryDialect } from "../connections/statement_cancel";
import { resetInstrumentsForTesting } from "../../telemetry";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../test_helpers/metrics_harness";
import { installSettings } from "../../test_helpers/settings_env";

describe("runWithQueryTimeout", () => {
   it("aborts fn's signal when the client goes away, with or without a timeout", async () => {
      for (const timeoutMs of [0, 60_000]) {
         const client = new AbortController();
         let seen: AbortSignal | undefined;
         const running = runWithQueryTimeout(
            (signal) =>
               new Promise<never>((_, reject) => {
                  seen = signal;
                  signal.addEventListener("abort", () =>
                     reject(signal.reason as Error),
                  );
               }),
            timeoutMs,
            client.signal,
         );
         client.abort(new Error("client disconnected"));
         await expect(running).rejects.toThrow("client disconnected");
         expect(seen?.aborted).toBe(true);
      }
   });

   it("starts aborted when the client is already gone", async () => {
      const client = new AbortController();
      client.abort(new Error("gone"));
      let aborted: boolean | undefined;
      // Answered as cancelled even though fn resolved: nobody reads it.
      await expect(
         runWithQueryTimeout(
            async (signal) => {
               aborted = signal.aborted;
            },
            60_000,
            client.signal,
         ),
      ).rejects.toBeInstanceOf(QueryCancelledError);
      expect(aborted).toBe(true);
   });

   it("returns the inner result when fn finishes before the timeout", async () => {
      const result = await runWithQueryTimeout(async (signal) => {
         expect(signal).toBeInstanceOf(AbortSignal);
         expect(signal.aborted).toBe(false);
         return "ok";
      }, 1000);
      expect(result).toBe("ok");
   });

   it("hands fn a signal even when the timeout is disabled (uniform contract)", async () => {
      // timeoutMs=0 is the "operator opted out" path. We still want
      // callers to be able to forward `signal` unconditionally; the
      // signal must exist, be an AbortSignal, and never fire.
      let observed: AbortSignal | undefined;
      const result = await runWithQueryTimeout(async (signal) => {
         observed = signal;
         await new Promise((r) => setTimeout(r, 10));
         return "still-here";
      }, 0);
      expect(result).toBe("still-here");
      expect(observed).toBeInstanceOf(AbortSignal);
      expect(observed?.aborted).toBe(false);
   });

   it("aborts the signal and throws QueryTimeoutError when fn exceeds the budget", async () => {
      let observedSignal: AbortSignal | undefined;
      await expect(
         runWithQueryTimeout(async (signal) => {
            observedSignal = signal;
            // Mimic a slow driver: resolve only when the signal aborts
            // (so the test doesn't hang). The thrown error from the
            // driver is irrelevant — runWithQueryTimeout owns the
            // verdict once the timer has fired.
            await new Promise<void>((_resolve, reject) => {
               signal.addEventListener("abort", () =>
                  reject(new Error("driver: aborted by AbortSignal")),
               );
            });
         }, 25),
      ).rejects.toBeInstanceOf(QueryTimeoutError);
      expect(observedSignal?.aborted).toBe(true);
      // The reason sentinel lets composed helpers (e.g. streaming
      // cap-abort) distinguish "publisher timeout" from "their own
      // abort" without coupling to message strings.
      expect(observedSignal?.reason).toBe(PUBLISHER_QUERY_TIMEOUT_REASON);
   });

   it("includes the configured timeout in the QueryTimeoutError message (operator can grep logs)", async () => {
      let caught: unknown;
      try {
         await runWithQueryTimeout(async (signal) => {
            await new Promise<void>((_resolve, reject) => {
               signal.addEventListener("abort", () =>
                  reject(new Error("driver aborted")),
               );
            });
         }, 17);
      } catch (err) {
         caught = err;
      }
      expect(caught).toBeInstanceOf(QueryTimeoutError);
      expect((caught as Error).message).toContain("17ms");
      expect((caught as Error).message).toContain("PUBLISHER_QUERY_TIMEOUT_MS");
   });

   it("re-throws non-timeout errors verbatim (does not mask driver failures)", async () => {
      // Driver fails *before* the timeout; we must surface its error
      // unchanged so the controller's normal error mapping kicks in
      // (502 ConnectionError, 400 BadRequestError, etc.) — wrapping
      // every failure in QueryTimeoutError would lie to clients.
      const driverError = new Error("upstream connection refused");
      await expect(
         runWithQueryTimeout(async () => {
            throw driverError;
         }, 1000),
      ).rejects.toBe(driverError);
   });

   it("does not wrap an error that happens to mention 'abort' if the timer never fired", async () => {
      // Edge case: a driver might surface its own AbortError for an
      // unrelated reason (e.g. caller canceled, transport reset). If
      // the publisher's timer never fired, the error is not ours and
      // must not be re-cast as QueryTimeoutError.
      const fakeAbort = Object.assign(new Error("aborted by something else"), {
         name: "AbortError",
      });
      await expect(
         runWithQueryTimeout(async () => {
            throw fakeAbort;
         }, 1000),
      ).rejects.toBe(fakeAbort);
   });

   it("answers a timeout 504 when the driver ignores the signal and finishes late (no late 200)", async () => {
      // A driver whose runSQL ignores abortSignal (MySQL, Trino, Postgres
      // before #2461, DuckDB before its interrupt) resolves after the timer.
      await expect(
         runWithQueryTimeout(async () => {
            await new Promise((r) => setTimeout(r, 60));
            return "late rows";
         }, 15),
      ).rejects.toBeInstanceOf(QueryTimeoutError);
   });

   it("answers a client abort as cancelled when the driver ignores the signal and finishes", async () => {
      const client = new AbortController();
      const running = runWithQueryTimeout(
         async () => {
            await new Promise((r) => setTimeout(r, 40));
            return "unread rows";
         },
         60_000,
         client.signal,
      );
      client.abort(new Error("client disconnected"));
      await expect(running).rejects.toBeInstanceOf(QueryCancelledError);
   });

   it("answers a client that left before the timer as cancelled, not as a timeout", async () => {
      const client = new AbortController();
      setTimeout(() => client.abort(new Error("client disconnected")), 5);
      // A driver that ignores the signal, still running when the timer fires.
      await expect(
         runWithQueryTimeout(
            () => new Promise((r) => setTimeout(() => r("rows"), 60)),
            20,
            client.signal,
         ),
      ).rejects.toBeInstanceOf(QueryCancelledError);
   });

   describe("telemetry", () => {
      let harness: MetricsHarness;
      /** Puts back a case's settings; the gauge reads them per scrape. */
      let restoreSettings: (() => void) | undefined;
      const installTimeout = (value: string): void => {
         restoreSettings = installSettings({
            env: { PUBLISHER_QUERY_TIMEOUT_MS: value },
         }).restore;
      };
      beforeEach(async () => {
         harness = await startMetricsHarness();
         // Drop cached instruments so they re-init against the new
         // provider; otherwise this test's writes go to a counter
         // bound to the *previous* provider's reader.
         resetInstrumentsForTesting();
      });
      afterEach(async () => {
         restoreSettings?.();
         restoreSettings = undefined;
         await harness.shutdown();
         resetInstrumentsForTesting();
      });

      /** Register the timeout gauge without firing a timeout. */
      async function primeTelemetry(): Promise<void> {
         await runWithQueryTimeout(async () => 0, 10_000);
      }

      it("publisher_query_timeout_total ticks each time the timer fires", async () => {
         // Establish baseline (0) before the trigger so this test
         // isn't sensitive to whatever else has happened earlier.
         expect(
            await harness.collectCounter("publisher_query_timeout_total"),
         ).toBe(0);
         await expect(
            runWithQueryTimeout(async (signal) => {
               await new Promise<void>((_resolve, reject) => {
                  signal.addEventListener("abort", () =>
                     reject(new Error("driver aborted")),
                  );
               });
            }, 15),
         ).rejects.toBeInstanceOf(QueryTimeoutError);
         expect(
            await harness.collectCounter("publisher_query_timeout_total"),
         ).toBe(1);
      });

      it("publisher_query_cancelled_total counts a timeout and a client abort, with the driver's part", async () => {
         const never = (signal: AbortSignal) =>
            new Promise<never>((_resolve, reject) => {
               signal.addEventListener("abort", () =>
                  reject(new Error("driver aborted")),
               );
            });
         await expect(
            runWithQueryTimeout(never, 10, undefined, {
               surface: "connection_sql",
               dialect: "snowflake",
               signalReachesDriver: true,
            }),
         ).rejects.toBeInstanceOf(QueryTimeoutError);
         const client = new AbortController();
         const running = runWithQueryTimeout(never, 0, client.signal, {
            surface: "mcp",
            dialect: "mysql",
            signalReachesDriver: true,
         });
         client.abort(new Error("client disconnected"));
         await expect(running).rejects.toBeInstanceOf(QueryCancelledError);
         // Unlabelled callers are not counted.
         await expect(runWithQueryTimeout(never, 10)).rejects.toBeInstanceOf(
            QueryTimeoutError,
         );
         expect(
            await harness.collectAttributes("publisher_query_cancelled_total"),
         ).toEqual([
            {
               reason: "timeout",
               surface: "connection_sql",
               dialect: "snowflake",
               cancelled_at_driver: "true",
            },
            {
               reason: "client",
               surface: "mcp",
               dialect: "mysql",
               cancelled_at_driver: "false",
            },
         ]);
         // The label says a cancel was asked of a driver that supports one,
         // not that the database confirmed it (no driver reports that).
         const help = await harness.collectDescription(
            "publisher_query_cancelled_total",
         );
         expect(help).toContain("asked to stop the statement");
         expect(help).toContain("not that the database confirmed it stopped");
      });

      it("publisher_query_cancelled_total reads a model query's dialect from the run", async () => {
         await expect(
            runWithQueryTimeout(
               async (signal) => {
                  noteQueryDialect(async () => "duckdb");
                  await new Promise((r) => setTimeout(r, 30));
                  signal.throwIfAborted();
               },
               10,
               undefined,
               { surface: "model", signalReachesDriver: true },
            ),
         ).rejects.toBeInstanceOf(QueryTimeoutError);
         // The dialect is read off the answer's path.
         await new Promise((r) => setTimeout(r, 0));
         expect(
            await harness.collectCounter("publisher_query_cancelled_total", {
               surface: "model",
               dialect: "duckdb",
               cancelled_at_driver: "false",
            }),
         ).toBe(1);
      });

      it("does NOT tick the counter on non-timeout errors (driver failed before deadline)", async () => {
         await expect(
            runWithQueryTimeout(async () => {
               throw new Error("upstream broken");
            }, 1000),
         ).rejects.toThrow("upstream broken");
         // A driver failure is not a timeout — the counter must
         // stay at zero or operators will chase phantom timeouts.
         expect(
            await harness.collectCounter("publisher_query_timeout_total"),
         ).toBe(0);
      });

      it("publisher_query_timeout_ms gauge is registered after the FIRST call, not just after a timeout fires", async () => {
         // Regression test for the lazy-init bug where the gauge
         // installed only inside the timeout branch — leaving
         // `publisher_query_timeout_ms` absent from `/metrics`
         // until the first 504. Operators tuning the timeout
         // BEFORE getting paged need this visible.
         installTimeout("30000");
         await runWithQueryTimeout(async () => "ok", 60_000);
         expect(await harness.collectGauge("publisher_query_timeout_ms")).toBe(
            30000,
         );
      });

      it("publisher_query_timeout_ms gauge reports the current config", async () => {
         installTimeout("42000");
         await primeTelemetry();
         expect(await harness.collectGauge("publisher_query_timeout_ms")).toBe(
            42000,
         );
      });

      it("publisher_query_timeout_ms gauge reports 0 when the timeout is opted out", async () => {
         installTimeout("0");
         await primeTelemetry();
         expect(await harness.collectGauge("publisher_query_timeout_ms")).toBe(
            0,
         );
      });

      it("publisher_query_timeout_ms gauge surfaces -1 on misconfig instead of crashing the scrape", async () => {
         installTimeout("garbage");
         await primeTelemetry();
         // Operators must be able to *see* misconfig in dashboards
         // — silently dropping the data point would hide the
         // problem until a query timed out.
         expect(await harness.collectGauge("publisher_query_timeout_ms")).toBe(
            -1,
         );
      });
   });

   it("clears the timer on success so the event loop can exit promptly", async () => {
      // Hard to assert directly without leaking implementation
      // internals. Proxy assertion: the call returns quickly and a
      // subsequent timer doesn't race us. If the timer leaked we'd
      // also see a QueryTimeoutError on the *next* call below — the
      // signal would already be aborted.
      const result = await runWithQueryTimeout(async () => "fast", 5000);
      expect(result).toBe("fast");
      // Run a second call: a leaked timer would have aborted the
      // first signal, but the second call gets its own signal so
      // this is really a smoke check.
      const result2 = await runWithQueryTimeout(async (signal) => {
         expect(signal.aborted).toBe(false);
         return "also-fast";
      }, 5000);
      expect(result2).toBe("also-fast");
   });
});
