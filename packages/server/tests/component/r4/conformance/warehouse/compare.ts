// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One warehouse case's verdict: its served answer against live, by the rules
 * conformance.component.spec.ts asserts under the shipped switch (rows equal,
 * strictly too; result metadata equal up to the two tolerances every stored
 * read has, field_difference.ts; and the tier the shape expects answered).
 * Kept as a pure function so the report and the assertion read one verdict.
 */

import {
   rowDifference,
   strictRowDifference,
} from "../../../../../src/test_helpers/conformance/answer_difference";
import type {
   Answer,
   Outcome,
} from "../../../../../src/test_helpers/conformance/package_runner";
import {
   fieldDifference,
   type Tolerance,
   tolerancesNeeded,
} from "../field_difference";
import type { Expect } from "../shapes";

/** Which leg answered, as the report names it. */
export function tierOfAnswer(answer: Answer): string {
   if (answer.servedBy !== "materialized") {
      return answer.servedBy === "live" ? "live" : `served:${answer.servedBy}`;
   }
   if (answer.via) {
      return `served:${answer.via}:${answer.servedFrom ?? "?"}`;
   }
   return `served:${answer.servedFrom ?? "?"}`;
}

export interface Verdict {
   /** Undefined when the case passes; else the first thing wrong. */
   failure?: string;
   /** What answered, for the report. */
   answeredBy: string;
   /** The tolerances the metadata needed. */
   tolerated: Tolerance[];
}

/** The served answer against live, at the tier `want` names. */
export function judge(
   live: Outcome | undefined,
   served: Outcome | undefined,
   want: Expect,
): Verdict {
   if (!live || !served) {
      return { failure: "not run", answeredBy: "-", tolerated: [] };
   }
   if ("error" in live) {
      return {
         failure: `live failed: ${live.error}`,
         answeredBy: "-",
         tolerated: [],
      };
   }
   if ("error" in served) {
      return {
         failure: `served failed: ${served.error}`,
         answeredBy: "error",
         tolerated: [],
      };
   }
   const l = live.answer;
   const s = served.answer;
   const answeredBy = tierOfAnswer(s);
   const fail = (failure: string, tolerated: Tolerance[] = []) => ({
      failure,
      answeredBy,
      tolerated,
   });
   const rows =
      rowDifference(l.rows, s.rows) ?? strictRowDifference(l.rows, s.rows);
   if (rows) return fail(`wrong rows: ${rows}`);
   const tolerated = tolerancesNeeded(l, s);
   const fields = fieldDifference(l, s, tolerated);
   if (fields) return fail(`wrong metadata: ${fields}`, tolerated);
   const skip = s.servedSkip ?? s.viewSkip;
   const skipped = skip
      ? ` (skipped: ${skip.reason ?? ""}${skip.detail ? ` ${skip.detail}` : ""})`
      : "";
   if (want === "live") {
      return s.servedBy === "live"
         ? { answeredBy, tolerated }
         : fail(`expected live, answered by ${answeredBy}`, tolerated);
   }
   if (want === "rollup" || want === "view") {
      return s.servedBy === want
         ? { answeredBy, tolerated }
         : fail(
              `expected ${want}, answered by ${answeredBy}${skipped}`,
              tolerated,
           );
   }
   // A database table is read by the served copy, never Malloy's build
   // manifest, as conformance.component.spec.ts asserts.
   if (
      s.servedBy !== "materialized" ||
      s.servedFrom !== "database" ||
      s.via !== "served_copy"
   ) {
      return fail(
         `expected the served copy of a database table, answered by ${answeredBy}${skipped}`,
         tolerated,
      );
   }
   return { answeredBy, tolerated };
}
