// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { defaultSessionsPerDestination, nativePoolSize } from "./storage";

describe("nativePoolSize", () => {
   const cpus = () => 6;
   const size = (uvThreadpoolSize: string | undefined, bun: boolean) =>
      nativePoolSize({ uvThreadpoolSize, bun, cpus });

   it("reads UV_THREADPOOL_SIZE when it is a positive integer, on either runtime", () => {
      expect(size("16", true)).toBe(16);
      expect(size("16", false)).toBe(16);
      expect(size(" 4 ", true)).toBe(4);
   });

   it("is the CPUs under Bun, and 4 under Node, when the variable is unset", () => {
      expect(size(undefined, true)).toBe(6);
      expect(size(undefined, false)).toBe(4);
   });

   it("ignores a value the runtime would not read as a size", () => {
      for (const bad of ["", "0", "-2", "abc", "1.5"]) {
         expect(size(bad, true)).toBe(6);
      }
   });

   it("caps at libuv's 1024", () => {
      expect(size("5000", false)).toBe(1024);
   });
});

describe("defaultSessionsPerDestination", () => {
   const sessions = (
      uvThreadpoolSize: string | undefined,
      bun: boolean,
      maxConcurrent: number,
   ) =>
      defaultSessionsPerDestination(
         nativePoolSize({ uvThreadpoolSize, bun, cpus: () => 6 }),
         maxConcurrent,
      );

   it("is half the native pool under Bun, for each UV_THREADPOOL_SIZE", () => {
      expect(sessions("16", true, 0)).toBe(8);
      expect(sessions("4", true, 0)).toBe(2);
      // Unset: the CPUs.
      expect(sessions(undefined, true, 0)).toBe(3);
   });

   it("is 2 under Node, whose pool is 4", () => {
      expect(sessions(undefined, false, 0)).toBe(2);
   });

   it("is capped by query.maxConcurrent only when that is above 0", () => {
      expect(sessions("16", true, 0)).toBe(8);
      expect(sessions("16", true, 32)).toBe(8);
      expect(sessions("16", true, 3)).toBe(3);
      expect(sessions("16", true, 1)).toBe(1);
   });

   it("is never below 1", () => {
      expect(sessions("1", true, 0)).toBe(1);
      expect(defaultSessionsPerDestination(0, 0)).toBe(1);
      expect(defaultSessionsPerDestination(1, 1)).toBe(1);
   });
});
