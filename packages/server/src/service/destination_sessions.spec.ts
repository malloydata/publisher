// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../logger";
import {
   defaultSessionsPerDestination,
   forgetDestinationSessions,
   noteDestinationSessions,
   resetDestinationSessionsForTesting,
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

describe("the destination sessions boot warning", () => {
   const limits = { sessionsPerDestination: 4, nativePool: 8 };
   let warn: ReturnType<typeof spyOn>;

   beforeEach(() => {
      resetDestinationSessionsForTesting();
      warn = spyOn(logger, "warn").mockImplementation(() => logger);
   });
   afterEach(() => {
      warn.mockRestore();
      resetDestinationSessionsForTesting();
   });

   const warnings = () =>
      warn.mock.calls.filter((call: unknown[]) =>
         String(call[0]).startsWith("Storage destinations hold"),
      );

   it("fires on the sum across environments, not per destination", () => {
      // Two destinations of 4 sessions each fit a pool of 8.
      noteDestinationSessions("/env-a", {}, 1, limits);
      noteDestinationSessions("/env-b", {}, 1, limits);
      expect(warnings()).toHaveLength(0);
      // A third, in either environment, does not: 12 > 8.
      noteDestinationSessions("/env-c", {}, 1, limits);
      expect(warnings()).toHaveLength(1);
      expect(String(warnings()[0][0])).toContain("12 DuckDB sessions");
      expect(String(warnings()[0][0])).toContain("8 native workers");
      expect(String(warnings()[0][0])).toContain(
         "PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION",
      );
      expect(String(warnings()[0][0])).toContain("UV_THREADPOOL_SIZE");
   });

   it("warns again only when a later destination raises the sum", () => {
      noteDestinationSessions("/env-a", {}, 3, limits);
      expect(warnings()).toHaveLength(1);
      // The same environment rebuilt with the same destinations: no repeat.
      noteDestinationSessions("/env-a", {}, 3, limits);
      expect(warnings()).toHaveLength(1);
      noteDestinationSessions("/env-b", {}, 1, limits);
      expect(warnings()).toHaveLength(2);
   });

   it("replaces an environment's count with its new generation's", () => {
      const first = {};
      const second = {};
      noteDestinationSessions("/env-a", first, 2, limits);
      noteDestinationSessions("/env-a", second, 2, limits);
      // The first generation's release must not drop the second's count.
      forgetDestinationSessions("/env-a", first);
      noteDestinationSessions("/env-b", {}, 1, limits);
      expect(warnings()).toHaveLength(1);
      expect(String(warnings()[0][0])).toContain("12 DuckDB sessions");
   });

   it("is quiet at one session per destination within the pool", () => {
      noteDestinationSessions("/env-a", {}, 8, {
         sessionsPerDestination: 1,
         nativePool: 8,
      });
      expect(warnings()).toHaveLength(0);
   });
});
