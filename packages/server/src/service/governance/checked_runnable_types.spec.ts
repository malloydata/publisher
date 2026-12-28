// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A query governance only CHECKED (`QueryGovernor.check()`, `/compile`) is
 * never run: a decidable row filter was admitted without its graft, so its
 * rows are no caller's answer. The brands make that a type error, which
 * `tsc` over the specs proves: each `@ts-expect-error` below fails the
 * typecheck if the line it marks ever compiles. Rule K-1,
 * docs/materialization-architecture.md, "Policy over data".
 */

import { describe, expect, it } from "bun:test";
import {
   compiledSQL,
   prepareAndRun,
   preparedSQL,
} from "../query/query_execution";
import type { CallerRunnable, CheckedRunnable } from "./governed_runnable";

/** Never called: it exists for the typecheck. */
export function brandsDoNotMix(
   checked: CheckedRunnable,
   governed: CallerRunnable,
): void {
   const run = {
      abortSignal: undefined,
      maxRows: 1,
      queryMetadata: () => undefined,
      shown: async ({ sql }: { sql: string }) => sql,
   };
   // @ts-expect-error a checked query cannot be run
   void prepareAndRun(checked, {}, run);
   // @ts-expect-error nor prepared as a run's SQL
   void preparedSQL(checked, {}, run.shown);
   // @ts-expect-error a governed query to run is not a check's result
   void compiledSQL(governed, {}, run.shown);
   // @ts-expect-error a checked query has no SQL method of its own
   void checked.getPreparedResult;
   // The one use it has: its SQL text.
   void compiledSQL(checked, {}, run.shown);
}

describe("CheckedRunnable", () => {
   it("is typed so it can be shown, never run (see the typecheck)", () => {
      expect(typeof brandsDoNotMix).toBe("function");
   });
});
