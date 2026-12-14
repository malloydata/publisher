// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it, spyOn } from "bun:test";
import { within } from "./deadline";

const never = new Promise<never>(() => undefined);

describe("within", () => {
   it("answers the work when it settles first", async () => {
      expect(await within(Promise.resolve(1), 1_000, () => "late")).toBe(1);
      await expect(
         within(Promise.reject(new Error("failed")), 1_000, () => "late"),
      ).rejects.toThrow("failed");
   });

   it("answers what late returns, or rejects with what it throws", async () => {
      expect(await within(never, 1, () => "late")).toBe("late");
      await expect(
         within(never, 1, () => {
            throw new Error("timed out");
         }),
      ).rejects.toThrow("timed out");
   });

   it("ignores the work's late rejection", async () => {
      let fail!: (e: Error) => void;
      const work = new Promise<never>((_, reject) => (fail = reject));
      expect(await within(work, 1, () => "late")).toBe("late");
      fail(new Error("after the deadline"));
      await new Promise((r) => setTimeout(r, 5));
   });

   describe("its timer", () => {
      const realSetTimeout = globalThis.setTimeout;
      let timers: ReturnType<typeof setTimeout>[] = [];
      let unrefd: ReturnType<typeof setTimeout>[] = [];
      const spies: { mockRestore(): void }[] = [];

      /** Records each timer `within` sets; spies on `clearTimeout`. */
      function watchTimers() {
         timers = [];
         unrefd = [];
         spies.push(
            spyOn(globalThis, "setTimeout").mockImplementation(((
               fn: () => void,
               ms?: number,
            ) => {
               const timer = realSetTimeout(fn, ms);
               const unref = timer.unref.bind(timer);
               timer.unref = () => {
                  unrefd.push(timer);
                  return unref();
               };
               timers.push(timer);
               return timer;
            }) as unknown as typeof setTimeout),
         );
         const cleared = spyOn(globalThis, "clearTimeout");
         spies.push(cleared);
         return cleared;
      }

      afterEach(() => {
         while (spies.length) spies.pop()!.mockRestore();
      });

      it("is unref'd when asked, and keeps the process open otherwise", async () => {
         watchTimers();
         await within(Promise.resolve(1), 60_000, () => "late", {
            unref: true,
         });
         await within(Promise.resolve(1), 60_000, () => "late");
         expect(timers).toHaveLength(2);
         expect(unrefd).toEqual([timers[0]]);
      });

      it("is cleared once the work settles", async () => {
         const cleared = watchTimers();
         await within(Promise.resolve(1), 60_000, () => "late");
         await within(
            Promise.reject(new Error("x")),
            60_000,
            () => "late",
         ).catch(() => undefined);
         expect(timers).toHaveLength(2);
         expect(cleared).toHaveBeenCalledWith(timers[0]);
         expect(cleared).toHaveBeenCalledWith(timers[1]);
      });
   });
});
