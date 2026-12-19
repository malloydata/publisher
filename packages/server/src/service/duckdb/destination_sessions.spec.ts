// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../logger";
import {
   DESTINATION_SESSIONS_WARN_INTERVAL_MS,
   defaultSessionsPerDestination,
   destinationSessionsReady,
   forgetDestinationSessions,
   noteDestinationSessions,
   resetDestinationSessionsForTesting,
   setDestinationSessionLimitsForTesting,
} from "./destination_sessions";
import { computeNativePoolSize } from "./statement_timing";

describe("the sessions-per-destination default", () => {
   /** Over the native pool statement_timing.ts detects (PR A's rule). */
   const sessions = (
      uvThreadpoolSize: string | undefined,
      runtime: "bun" | "node",
      maxConcurrent: number,
      cpus = 6,
   ) =>
      defaultSessionsPerDestination(
         computeNativePoolSize({
            uvThreadpoolSize,
            gomaxprocs: undefined,
            bunCpus: runtime === "bun" ? cpus : undefined,
         }),
         maxConcurrent,
      );

   it("is half the native pool under Bun, for each UV_THREADPOOL_SIZE", () => {
      expect(sessions("16", "bun", 0)).toBe(8);
      expect(sessions("4", "bun", 0)).toBe(2);
      // Unset: the CPUs.
      expect(sessions(undefined, "bun", 0)).toBe(3);
      expect(sessions(undefined, "bun", 0, 4)).toBe(2);
   });

   it("is 2 under Node, whose pool is 4", () => {
      expect(sessions(undefined, "node", 0)).toBe(2);
      expect(sessions("16", "node", 0)).toBe(8);
   });

   it("is capped by query.maxConcurrent only when that is above 0", () => {
      expect(sessions("16", "bun", 0)).toBe(8);
      expect(sessions("16", "bun", 32)).toBe(8);
      expect(sessions("16", "bun", 3)).toBe(3);
      expect(sessions("16", "bun", 1)).toBe(1);
   });

   it("is never below 1", () => {
      expect(sessions("1", "node", 0)).toBe(1);
      expect(defaultSessionsPerDestination(0, 0)).toBe(1);
      expect(defaultSessionsPerDestination(1, 1)).toBe(1);
   });
});

describe("the destination sessions warning", () => {
   let warn: ReturnType<typeof spyOn>;
   let clock = 0;
   let timers: { run: () => void; ms: number }[] = [];
   const setTimer = (run: () => void, ms: number) => {
      const timer = { run, ms };
      timers.push(timer);
      return () => {
         timers = timers.filter((t) => t !== timer);
      };
   };

   beforeEach(() => {
      timers = [];
      resetDestinationSessionsForTesting({ now: () => clock, setTimer });
      clock = 0;
      warn = spyOn(logger, "warn").mockImplementation(() => logger);
   });
   afterEach(() => {
      warn.mockRestore();
      resetDestinationSessionsForTesting();
   });

   const warnings = () =>
      warn.mock.calls
         .map((call: unknown[]) => String(call[0]))
         .filter((m: string) => m.startsWith("Storage destinations can open"));

   /** `n` environments with one DuckLake destination each. */
   const register = (n: number, from = 0) => {
      for (let i = from; i < from + n; i++) {
         noteDestinationSessions(`/env-${i}`, {}, 1);
      }
   };

   it("says nothing while environments load, and once when the server is ready", () => {
      setDestinationSessionLimitsForTesting({
         sessionsPerDestination: 8,
         nativePool: 16,
      });
      register(20);
      expect(warnings()).toHaveLength(0);
      destinationSessionsReady();
      expect(warnings()).toHaveLength(1);
      expect(warnings()[0]).toContain("160 DuckDB sessions");
      expect(warnings()[0]).toContain("16 native workers");
      // A ceiling: members join as reads arrive.
      expect(warnings()[0]).toContain("at most");
   });

   it("fires on the sum across environments, not per destination", () => {
      setDestinationSessionLimitsForTesting({
         sessionsPerDestination: 4,
         nativePool: 8,
      });
      register(2);
      destinationSessionsReady();
      expect(warnings()).toHaveLength(0);
      // A third destination: 12 > 8.
      register(1, 2);
      expect(warnings()).toHaveLength(1);
      expect(warnings()[0]).toContain("12 DuckDB sessions");
   });

   it("never warns at one session per destination, the behaviour before the pool", () => {
      setDestinationSessionLimitsForTesting({
         sessionsPerDestination: 1,
         nativePool: 16,
      });
      register(20);
      destinationSessionsReady();
      register(5, 20);
      expect(warnings()).toHaveLength(0);
   });

   it("recommends lowering the setting only when that brings the sum within the pool", () => {
      setDestinationSessionLimitsForTesting({
         sessionsPerDestination: 4,
         nativePool: 8,
      });
      register(3);
      destinationSessionsReady();
      // 3 destinations fit 8 workers at 2 sessions each.
      expect(warnings()[0]).toContain(
         "PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION to 2",
      );
      expect(warnings()[0]).toContain("UV_THREADPOOL_SIZE");

      resetDestinationSessionsForTesting({ now: () => clock, setTimer });
      warn.mockClear();
      setDestinationSessionLimitsForTesting({
         sessionsPerDestination: 4,
         nativePool: 8,
      });
      register(10);
      destinationSessionsReady();
      // 10 destinations exceed 8 workers even at one session each.
      expect(warnings()[0]).not.toContain(
         "PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION to",
      );
      expect(warnings()[0]).toContain("UV_THREADPOOL_SIZE");
   });

   it("after boot, warns for a destination that raises the sum, at most once per interval", () => {
      setDestinationSessionLimitsForTesting({
         sessionsPerDestination: 4,
         nativePool: 8,
      });
      register(3);
      destinationSessionsReady();
      expect(warnings()).toHaveLength(1);
      register(1, 3);
      register(1, 4);
      expect(warnings()).toHaveLength(1);
      clock += DESTINATION_SESSIONS_WARN_INTERVAL_MS;
      register(1, 5);
      expect(warnings()).toHaveLength(2);
      // A rebuild that does not raise the sum says nothing.
      clock += DESTINATION_SESSIONS_WARN_INTERVAL_MS;
      noteDestinationSessions("/env-5", {}, 1);
      expect(warnings()).toHaveLength(2);
   });

   it("logs a sum it held back once the interval ends, unless it fell back within the pool", () => {
      setDestinationSessionLimitsForTesting({
         sessionsPerDestination: 4,
         nativePool: 8,
      });
      register(3);
      destinationSessionsReady();
      expect(warnings()).toHaveLength(1);
      // Held back: within the interval of the first warning.
      register(1, 3);
      expect(warnings()).toHaveLength(1);
      expect(timers).toHaveLength(1);
      expect(timers[0]!.ms).toBe(DESTINATION_SESSIONS_WARN_INTERVAL_MS);
      clock += DESTINATION_SESSIONS_WARN_INTERVAL_MS;
      timers.shift()!.run();
      expect(warnings()).toHaveLength(2);
      expect(warnings()[1]).toContain("16 DuckDB sessions");

      // Held back again, then the destinations go before the re-check.
      register(1, 4);
      expect(timers).toHaveLength(1);
      // Each environment rebuilt with no destination left.
      for (let i = 0; i < 5; i++) noteDestinationSessions(`/env-${i}`, {}, 0);
      clock += DESTINATION_SESSIONS_WARN_INTERVAL_MS;
      timers.shift()!.run();
      expect(warnings()).toHaveLength(2);
   });

   it("replaces an environment's count with its new generation's", () => {
      setDestinationSessionLimitsForTesting({
         sessionsPerDestination: 4,
         nativePool: 8,
      });
      const first = {};
      const second = {};
      noteDestinationSessions("/env-a", first, 2);
      noteDestinationSessions("/env-a", second, 2);
      // The first generation's release must not drop the second's count.
      forgetDestinationSessions("/env-a", first);
      noteDestinationSessions("/env-b", {}, 1);
      destinationSessionsReady();
      expect(warnings()).toHaveLength(1);
      expect(warnings()[0]).toContain("12 DuckDB sessions");
   });
});
