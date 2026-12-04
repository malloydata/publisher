// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   BuildInstructionsInvalidError,
   BuildPlanRefreshingError,
   errorMapping,
} from "../../errors";
import type { PlannedExtract } from "../materialization/domain/extract_generation";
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
});
