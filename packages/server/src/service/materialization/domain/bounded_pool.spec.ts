// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { runBounded } from "./bounded_pool";

/** A task that records its start and end, and finishes when told. */
function gated(log: string[], name: string) {
   let release!: () => void;
   const done = new Promise<void>((r) => (release = r));
   const task = async () => {
      log.push(`start ${name}`);
      await done;
      log.push(`end ${name}`);
      return name;
   };
   return { task, release };
}

const tick = () => new Promise((r) => setTimeout(r, 0));

describe("a bounded pool", () => {
   it("runs at most its limit at once, starting each in order as a slot frees", async () => {
      const log: string[] = [];
      const t = ["a", "b", "c", "d"].map((n) => gated(log, n));
      const run = runBounded(
         t.map((g) => g.task),
         2,
      );
      await tick();
      expect(log).toEqual(["start a", "start b"]);
      t[1].release();
      await tick();
      expect(log).toEqual(["start a", "start b", "end b", "start c"]);
      t[0].release();
      t[2].release();
      t[3].release();
      expect(await run).toEqual(["a", "b", "c", "d"]);
   });

   it("answers results in the tasks' order, whatever order they finish in", async () => {
      const log: string[] = [];
      const t = ["a", "b", "c"].map((n) => gated(log, n));
      const run = runBounded(
         t.map((g) => g.task),
         3,
      );
      t[2].release();
      t[1].release();
      t[0].release();
      expect(await run).toEqual(["a", "b", "c"]);
   });

   it("starts every task when the limit is above their count, and none of an empty list", async () => {
      const log: string[] = [];
      const t = ["a", "b"].map((n) => gated(log, n));
      const run = runBounded(
         t.map((g) => g.task),
         4,
      );
      await tick();
      expect(log).toEqual(["start a", "start b"]);
      t.forEach((g) => g.release());
      await run;
      expect(await runBounded([], 4)).toEqual([]);
   });

   it("rejects with the first task that rejects, and starts no task after it on that slot", async () => {
      const started: string[] = [];
      const run = runBounded(
         ["a", "b", "c"].map((n) => async () => {
            started.push(n);
            if (n === "a") throw new Error("a failed");
            return n;
         }),
         1,
      );
      await expect(run).rejects.toThrow("a failed");
      expect(started).toEqual(["a"]);
   });
});
