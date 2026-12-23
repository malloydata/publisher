// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { backgroundWorkInFlight } from "../core/background_work";
import { InputCheckQueue } from "./input_check_queue";

/** Queues checks that run until `end`, and records the order they start in. */
function queueOf(limits: {
   total: number;
   perConnection: number;
   overdueMs?: number;
}) {
   const queue = new InputCheckQueue({ overdueMs: 60_000, ...limits });
   const started: string[] = [];
   const ends = new Map<string, () => void>();
   return {
      queue,
      started,
      add(key: string, ...connections: string[]) {
         queue.add(key, {
            connections: () => new Set(connections),
            run: () => {
               started.push(key);
               return new Promise((resolve) => ends.set(key, resolve));
            },
         });
      },
      async end(key: string) {
         ends.get(key)!();
         await Bun.sleep(0);
      },
   };
}

describe("the queue of background input checks", () => {
   it("starts a version on another connection past those waiting for one that does not answer", async () => {
      const { queue, started, add, end } = queueOf({
         total: 4,
         perConnection: 2,
      });
      for (const key of ["h1", "h2", "h3", "h4", "h5"]) add(key, "hung");
      add("both", "hung", "fine");
      add("ok", "fine");
      await Bun.sleep(0);
      expect(started).toEqual(["h1", "h2", "ok"]);
      expect(queue.isWaiting("h3")).toBe(true);
      expect(queue.isWaiting("ok")).toBe(false);
      await end("h1");
      expect(started).toEqual(["h1", "h2", "ok", "h3"]);
   });

   it("runs no more than its total at once, and counts only those that run as background work", async () => {
      const before = backgroundWorkInFlight();
      const { started, add, end } = queueOf({ total: 2, perConnection: 2 });
      for (const key of ["a", "b", "c"]) add(key, key);
      expect(started).toEqual([]);
      await Bun.sleep(0);
      expect(started).toEqual(["a", "b"]);
      expect(backgroundWorkInFlight()).toBe(before + 2);
      await end("a");
      expect(started).toEqual(["a", "b", "c"]);
      await end("b");
      await end("c");
      expect(backgroundWorkInFlight()).toBe(before);
   });

   it("keeps a place on each connection for a check that has waited long, and leaves the others the rest", async () => {
      const { started, add, end } = queueOf({
         total: 8,
         perConnection: 2,
         overdueMs: 0,
      });
      for (const key of ["a1", "a2"]) add(key, "a");
      add("both", "a", "b");
      for (const key of ["b1", "b2"]) add(key, "b");
      add("a3", "a");
      await Bun.sleep(0);
      // "b" still serves one other check while "a" is full.
      expect(started).toEqual(["a1", "a2", "b1"]);
      await end("a1");
      // Its place, not a3's, which came later.
      expect(started).toEqual(["a1", "a2", "b1", "both"]);
      await end("a2");
      expect(started).toEqual(["a1", "a2", "b1", "both", "a3"]);
   });

   it("holds one check per version", async () => {
      const { started, add, end } = queueOf({ total: 1, perConnection: 1 });
      add("first");
      add("again");
      add("again");
      await Bun.sleep(0);
      await end("first");
      await end("again");
      expect(started).toEqual(["first", "again"]);
   });
});
