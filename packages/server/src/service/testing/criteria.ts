// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a test measures, and the value it allows, read off its declaration:
 * `Repeated order_id`, expected `0`; `Row count`, expected `≥ 1`; `Age of
 * newest loaded_at`, expected `≤ 24h`. The run supplies the actual value (a
 * count or an age, never a row value), so a result reads as one line:
 * `Repeated order_id  Expected 0  Actual 1`.
 */

import type { TestDeclaration } from "./test_note";

export interface Measure {
   /** What is counted or measured. */
   label: string;
   /** The value the test allows. */
   expected: string;
}

function range(min?: number, max?: number): string {
   if (min !== undefined && max !== undefined) return `${min} to ${max}`;
   if (min !== undefined) return `≥ ${min}`;
   return `≤ ${max}`;
}

/** What the test measures and the value it allows. */
export function measureOf(test: TestDeclaration): Measure {
   const allowed = test.maxFailures > 0 ? `≤ ${test.maxFailures}` : "0";
   const field = test.subject.split(".").slice(1).join(".");
   if (test.check.kind === "query") {
      const e = test.check.expect;
      switch (e.kind) {
         case "rows":
            return {
               label: "Rows different from expect.rows",
               expected: allowed,
            };
         case "file":
            return {
               label: `Rows different from ${e.file}`,
               expected: allowed,
            };
         case "empty":
            return { label: "Rows returned", expected: allowed };
         case "refused": {
            const why = [e.outcome, e.error].filter(Boolean).join(", ");
            return {
               label: "Outcome",
               expected: why ? `refused (${why})` : "refused",
            };
         }
      }
   }
   const c = test.check.check;
   const cols = (fields?: string[]) => (fields ?? [field]).join(", ");
   switch (c.kind) {
      case "unique":
         return { label: `Repeated ${cols(c.fields)}`, expected: allowed };
      case "not_null":
         return { label: `Empty ${cols(c.fields)}`, expected: allowed };
      case "accepted_values":
         return {
            label: `Values outside ${c.values.map((v) => String(v)).join(", ")}`,
            expected: allowed,
         };
      case "relationships":
         return {
            label: `${cols(c.fields)} not in ${c.to.join(", ")}`,
            expected: allowed,
         };
      case "range": {
         const name = field || test.subject;
         const label =
            c.min !== undefined && c.max !== undefined
               ? `${name} outside ${c.min} to ${c.max}`
               : c.min !== undefined
                 ? `${name} below ${c.min}`
                 : `${name} above ${c.max}`;
         return { label, expected: allowed };
      }
      case "rows":
         return { label: "Row count", expected: range(c.min, c.max) };
      case "recency":
         return {
            label: `Age of newest ${c.field}`,
            expected: `≤ ${c.maxAge}`,
         };
      case "use":
         return { label: `Rows from ${c.target}`, expected: allowed };
      case "join_fanout":
         return { label: `Rows repeated through ${c.join}`, expected: "0" };
   }
}
