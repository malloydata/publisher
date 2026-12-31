// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import {
   BuildInstructionsInvalidError,
   BuildPlanRefreshingError,
   errorMapping,
} from "../../errors";
import type { PlannedExtract } from "./domain/extract_generation";
import { ExtractPlanState } from "./extract_plan_state";

const PLANNED = [
   { address: "orders__x0000000000000001" },
] as never as readonly PlannedExtract[];

/** A planning that settles when `settle` is called. */
function deferred() {
   let settle!: (plan: readonly PlannedExtract[]) => void;
   let fail!: (error: Error) => void;
   const promise = new Promise<readonly PlannedExtract[]>((resolve, reject) => {
      settle = resolve;
      fail = reject;
   });
   return { promise, settle, fail };
}

function stateOf(timeoutMs: number, failures: unknown[] = []) {
   return new ExtractPlanState(
      () => "sales",
      (error) => failures.push(error),
      timeoutMs,
   );
}

describe("a package's extract plan", () => {
   it("is the plan its planning made, within the bound", async () => {
      const state = stateOf(1_000);
      await state.refresh(async () => PLANNED);
      expect(state.current()).toEqual(PLANNED);
   });

   it("is pending, a retryable 503 and never a 400, while a slow planning outlasts its bound, and lands when it settles", async () => {
      const state = stateOf(10);
      const slow = deferred();
      const started = Date.now();
      await state.refresh(() => slow.promise);
      // The load is not held past the bound.
      expect(Date.now() - started).toBeLessThan(1_000);
      let refusal: unknown;
      try {
         state.current();
      } catch (error) {
         refusal = error;
      }
      expect(refusal).toBeInstanceOf(BuildPlanRefreshingError);
      expect(refusal).not.toBeInstanceOf(BuildInstructionsInvalidError);
      expect(errorMapping(refusal).status).toBe(503);
      expect((refusal as Error).message).toContain("sales");
      slow.settle(PLANNED);
      await slow.promise;
      await Promise.resolve();
      expect(state.current()).toEqual(PLANNED);
   });

   it("lands only the latest planning: an earlier one settling late does not replace it", async () => {
      const state = stateOf(10);
      const early = deferred();
      await state.refresh(() => early.promise);
      await state.refresh(async () => []);
      early.settle(PLANNED);
      await early.promise;
      await Promise.resolve();
      expect(state.current()).toEqual([]);
   });

   it("keeps the plan it had, no longer pending, when a slow planning fails", async () => {
      const failures: unknown[] = [];
      const state = stateOf(10, failures);
      await state.refresh(async () => PLANNED);
      const slow = deferred();
      await state.refresh(() => slow.promise);
      expect(() => state.current()).toThrow(BuildPlanRefreshingError);
      slow.fail(new Error("origin unreachable"));
      await slow.promise.catch(() => undefined);
      await Promise.resolve();
      expect(state.current()).toEqual(PLANNED);
      expect(failures.map((e) => (e as Error).message)).toEqual([
         "origin unreachable",
      ]);
   });

   it("still tells the last plan while a later one is made, and none before the first lands", async () => {
      const state = stateOf(10);
      expect(state.last).toBeUndefined();
      expect(state.failedFirst).toBe(false);
      await state.refresh(async () => {
         throw new Error("origin unreachable");
      });
      expect(state.last).toBeUndefined();
      expect(state.failedFirst).toBe(true);
      await state.refresh(async () => PLANNED);
      expect(state.failedFirst).toBe(false);
      const slow = deferred();
      await state.refresh(() => slow.promise);
      expect(() => state.current()).toThrow(BuildPlanRefreshingError);
      expect(state.last).toEqual(PLANNED);
      slow.settle([]);
      await slow.promise;
      await Promise.resolve();
      expect(state.last).toEqual([]);
   });

   it("plans what is undecided again before a run, which waits at most the bound and goes on with the plan in force", async () => {
      const undecided = [
         { ...PLANNED[0], refusal: { undecided: "build" } },
      ] as never as readonly PlannedExtract[];
      const state = stateOf(10);
      await state.refresh(async () => undecided);
      const slow = deferred();
      let made = 0;
      const settle = () =>
         state.settle(
            () => {
               made++;
               return slow.promise;
            },
            async () => {},
         );
      // The second run waits for the planning that the first one began.
      for (let run = 0; run < 2; run++) {
         await settle();
         expect(made).toBe(1);
         expect(state.current()).toEqual(undecided);
      }
      slow.settle(PLANNED);
      await settle();
      expect(state.current()).toEqual(PLANNED);
      // Nothing is undecided now.
      await settle();
      expect(made).toBe(1);
   });

   it("plans again in the background, one at a time and ever less often, keeping the plan until the next lands", async () => {
      const now = spyOn(Date, "now");
      let clock = 1_000_000;
      now.mockImplementation(() => clock);
      try {
         const failures: unknown[] = [];
         const state = stateOf(1_000, failures);
         await state.refresh(async () => PLANNED);
         let made = 0;
         const again = async (
            plan: () => Promise<readonly PlannedExtract[]>,
         ) => {
            state.again(async () => {
               made++;
               return plan();
            });
            await new Promise((resolve) => setImmediate(resolve));
         };
         const slow = deferred();
         await again(() => slow.promise);
         await again(() => slow.promise);
         expect(made).toBe(1);
         expect(state.current()).toEqual(PLANNED);
         slow.settle([]);
         await new Promise((resolve) => setImmediate(resolve));
         expect(state.current()).toEqual([]);
         // Each waits twice as long as the one before, to a minute.
         for (const wait of [5, 10, 20, 40, 60, 60]) {
            const before = made;
            clock += wait * 1_000 - 1;
            await again(async () => {
               throw new Error("origin unreachable");
            });
            expect(made).toBe(before);
            clock += 1;
            await again(async () => {
               throw new Error("origin unreachable");
            });
            expect(made).toBe(before + 1);
         }
         expect(failures).toHaveLength(6);
         expect(state.current()).toEqual([]);
      } finally {
         now.mockRestore();
      }
   });

   it("drops a background plan that a load's planning overtook", async () => {
      const state = stateOf(1_000);
      const slow = deferred();
      let landed = 0;
      state.again(
         () => slow.promise,
         async () => {
            landed++;
         },
      );
      await state.refresh(async () => PLANNED);
      slow.settle([]);
      await new Promise((resolve) => setImmediate(resolve));
      expect(state.current()).toEqual(PLANNED);
      expect(landed).toBe(0);
   });
});
