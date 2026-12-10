// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A test's pass criteria in words, read off its declaration ("no repeated
 * order_id", "newest loaded_at within 24h"), and what a run found when the
 * executor did not say ("1 failing row"). Shown as "Expected" and "Actual"
 * wherever a result is: the values are the author's own, the counts and ages
 * the run's, never a row value.
 */

import type { TestDeclaration } from "./test_note";

function rowsWord(n: number): string {
   return `${n} row${n === 1 ? "" : "s"}`;
}

function bounds(min?: number, max?: number, unit = ""): string {
   if (min !== undefined && max !== undefined)
      return `between ${min} and ${max}${unit}`;
   if (min !== undefined) return `at least ${min}${unit}`;
   return `at most ${max}${unit}`;
}

/** What the test requires, from its declaration. */
export function expectedOf(test: TestDeclaration): string {
   const allowed =
      test.maxFailures > 0 ? `, up to ${test.maxFailures} allowed` : "";
   const field = test.subject.split(".").slice(1).join(".");
   if (test.check.kind === "query") {
      const e = test.check.expect;
      switch (e.kind) {
         case "rows":
            return `the ${rowsWord(e.rows.length)} in expect.rows`;
         case "file":
            return `the rows in ${e.file}`;
         case "empty":
            return `no rows${allowed}`;
         case "refused":
            return `refused${e.outcome ? ` (${e.outcome}${e.error ? `, ${e.error}` : ""})` : e.error ? ` (${e.error})` : ""}`;
      }
   }
   const c = test.check.check;
   switch (c.kind) {
      case "unique":
         return `no repeated ${(c.fields ?? [field]).join(", ")}${allowed}`;
      case "not_null":
         return `no empty ${(c.fields ?? [field]).join(", ") || "value"}${allowed}`;
      case "accepted_values":
         return `only ${c.values.map((v) => String(v)).join(", ")}${allowed}`;
      case "relationships":
         return `every ${(c.fields ?? [field]).join(", ")} found in ${c.to.join(", ")}${allowed}`;
      case "range":
         return `${field || "values"} ${bounds(c.min, c.max)}${allowed}`;
      case "rows": {
         const last = c.max ?? c.min ?? 0;
         return `${bounds(c.min, c.max)} ${last === 1 ? "row" : "rows"}`;
      }
      case "recency":
         return `newest ${c.field} within ${c.maxAge}`;
      case "use":
         return `no rows from ${c.target}${allowed}`;
      case "join_fanout":
         return `no rows repeated through ${c.join}`;
   }
}

/** What the run found, when the executor did not word it: the failure count. */
export function actualOf(failures: number): string {
   return failures === 0 ? "no failing rows" : `${rowsWord(failures)} failing`;
}
