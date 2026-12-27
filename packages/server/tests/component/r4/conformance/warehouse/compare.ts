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
   /**
    * Undefined when the served answer equals live's, rows and metadata (the
    * tier aside); else how it differs. A declared gap of a kind whose answer
    * is still live's is held to this.
    */
   answerFailure?: string;
   /** What answered, for the report. */
   answeredBy: string;
   /** The tolerances the metadata needed. */
   tolerated: Tolerance[];
}

/**
 * The served answer against live, at the tier `want` names, after a build
 * that settled as `buildStatus`: a case passes only after a build that
 * committed, so an answer expected live cannot pass on a broken build.
 */
export function judge(
   live: Outcome | undefined,
   served: Outcome | undefined,
   want: Expect,
   buildStatus: string | undefined,
): Verdict {
   const verdict = judgeAnswer(live, served, want);
   if (!verdict.failure && buildStatus !== "MANIFEST_FILE_READY") {
      verdict.failure = `the build settled as ${buildStatus ?? "absent"}, not MANIFEST_FILE_READY`;
   }
   return verdict;
}

function judgeAnswer(
   live: Outcome | undefined,
   served: Outcome | undefined,
   want: Expect,
): Verdict {
   if (!live || !served) {
      return {
         failure: "not run",
         answerFailure: "not run",
         answeredBy: "-",
         tolerated: [],
      };
   }
   if ("error" in live) {
      const failure = `live failed: ${live.error}`;
      return {
         failure,
         answerFailure: failure,
         answeredBy: "-",
         tolerated: [],
      };
   }
   if ("error" in served) {
      const failure = `served failed: ${served.error}`;
      return {
         failure,
         answerFailure: failure,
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
   const differs = (failure: string, tolerated: Tolerance[] = []) => ({
      ...fail(failure, tolerated),
      answerFailure: failure,
   });
   const rows =
      rowDifference(l.rows, s.rows) ?? strictRowDifference(l.rows, s.rows);
   if (rows) return differs(`wrong rows: ${rows}`);
   const tolerated = tolerancesNeeded(l, s);
   const fields = fieldDifference(l, s, tolerated);
   if (fields) return differs(`wrong metadata: ${fields}`, tolerated);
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
