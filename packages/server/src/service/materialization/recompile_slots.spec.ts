// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { RECOMPILE_CONCURRENCY, withRecompileSlot } from "./recompile_slots";

/**
 * One destination change or DuckLake reopen recompiles the served copies of
 * every package and cached version that judged; the recompiles share a
 * small process-wide limit, so they never all compile at once.
 */
describe("withRecompileSlot", () => {
   it("runs at most RECOMPILE_CONCURRENCY recompiles at once, every one in the end", async () => {
      let running = 0;
      let most = 0;
      const releases: (() => void)[] = [];
      const done: number[] = [];
      const runs = Array.from({ length: 6 }, (_, i) =>
         withRecompileSlot(async () => {
            running++;
            most = Math.max(most, running);
            await new Promise<void>((r) => releases.push(r));
            running--;
            done.push(i);
         }),
      );
      for (let i = 0; i < 20; i++) await Promise.resolve();
      expect(running).toBe(RECOMPILE_CONCURRENCY);
      while (done.length < runs.length) {
         releases.shift()?.();
         for (let i = 0; i < 20; i++) await Promise.resolve();
      }
      await Promise.all(runs);
      expect(most).toBe(RECOMPILE_CONCURRENCY);
      expect(done.sort()).toEqual([0, 1, 2, 3, 4, 5]);
   });

   it("frees its slot when a recompile throws", async () => {
      const failures = Array.from({ length: RECOMPILE_CONCURRENCY }, () =>
         withRecompileSlot(async () => {
            throw new Error("compile failed");
         }).catch(() => "failed"),
      );
      expect(await Promise.all(failures)).toEqual(
         Array(RECOMPILE_CONCURRENCY).fill("failed"),
      );
      expect(await withRecompileSlot(async () => "ran")).toBe("ran");
   });
});
