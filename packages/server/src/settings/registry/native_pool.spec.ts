// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { nativePoolSize } from "./storage";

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
