// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a result shows beside its name, read off the test's declaration: the
 * value it allows (`0`, `≥ 1`, `≤ 24h`), and only the settings its name does
 * not already say. `orders.unique` names no column, so it carries
 * `Columns order_id`; `orders.region_code.not_null` already names its field
 * and check, so it carries nothing. The run supplies the actual value (a count
 * or an age, never a row value).
 */

import type { TestDeclaration } from "./test_note";

export interface Detail {
   label: string;
   value: string;
}

export interface Criteria {
   /** The settings the test's name does not say, in reading order. */
   details: Detail[];
   /** The value the test allows. */
   expected: string;
   /**
    * What `expected` and the run's `actual` hold: `failures`, the failing
    * rows or values that `max_failures=` bounds; `value`, the row count or
    * the newest row's age itself; or `outcome`, a refusal.
    */
   measure: "failures" | "value" | "outcome";
}

function range(min?: number, max?: number): string {
   if (min !== undefined && max !== undefined) return `${min} to ${max}`;
   if (min !== undefined) return `≥ ${min}`;
   return `≤ ${max}`;
}

/** The value a test allows, and the settings its name leaves out. */
export function criteriaOf(test: TestDeclaration): Criteria {
   const allowed = test.maxFailures > 0 ? `≤ ${test.maxFailures}` : "0";
   const plain = (...details: Detail[]): Criteria => ({
      details,
      expected: allowed,
      measure: "failures",
   });
   if (test.check.kind === "query") {
      const e = test.check.expect;
      switch (e.kind) {
         case "file":
            return plain({ label: "Compared to", value: e.file });
         case "rows":
         case "empty":
            return plain();
         case "refused": {
            const why = [e.outcome, e.error].filter(Boolean).join(", ");
            return {
               details: [],
               expected: why ? `refused (${why})` : "refused",
               measure: "outcome",
            };
         }
      }
   }
   const c = test.check.check;
   // A field test's name carries its field; a source test's does not, and
   // neither does a custom name= on a field.
   const columns = (fields?: string[]): Detail[] =>
      fields?.length
         ? [{ label: "Columns", value: fields.join(", ") }]
         : ownField();
   const ownField = (): Detail[] => {
      const dot = test.subject.indexOf(".");
      if (dot < 0 || test.name.startsWith(`${test.subject}.`)) return [];
      return [{ label: "Field", value: test.subject.slice(dot + 1) }];
   };
   switch (c.kind) {
      case "unique":
      case "not_null":
         return plain(...columns(c.fields));
      case "accepted_values":
         return plain(...ownField(), {
            label: "Allowed",
            value: c.values.map((v) => String(v)).join(", "),
         });
      case "relationships":
         return plain(...columns(c.fields), {
            label: "References",
            value: c.to.join(", "),
         });
      case "range":
         return plain(...ownField(), {
            label: "Range",
            value: range(c.min, c.max),
         });
      // A row count or an age is one failure or none: with max_failures=
      // set, the bound is a setting and the failures allowed are compared.
      case "rows":
         return test.maxFailures > 0
            ? plain({ label: "Rows", value: range(c.min, c.max) })
            : { details: [], expected: range(c.min, c.max), measure: "value" };
      case "recency":
         return test.maxFailures > 0
            ? plain(
                 { label: "Field", value: c.field },
                 { label: "Max age", value: c.maxAge },
              )
            : {
                 details: [{ label: "Field", value: c.field }],
                 expected: `≤ ${c.maxAge}`,
                 measure: "value",
              };
      case "use":
         // A custom name may not say which view it runs.
         return test.name.split(".").includes(c.target)
            ? plain()
            : plain({ label: "View", value: c.target });
      case "join_fanout":
         return plain();
   }
}
