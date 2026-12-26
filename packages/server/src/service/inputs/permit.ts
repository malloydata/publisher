// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The permit: leave to run SQL that reads live inputs, asked for before a
 * query, a SQL text or a step of a build runs, and never kept.
 *
 * Ask only once the access rules have admitted the caller: an answer other
 * than a permit says something of the data, and asking may start a check.
 */

import type { InputChecker, InputState, VersionInput } from "./checker";
import type { Permit } from "./permit_proof";
import type { LiveReads } from "./query_reads";

/** Why SQL may not run. Its facts are the operator's; what a caller hears is made from them. */
type PermitRefusal =
   /** The version's contract holds no such relation, so nothing can judge it. */
   | ({ kind: "outside" } & LiveReads["outside"][number])
   | {
        kind: "input";
        input: VersionInput;
        finding: Extract<InputState["verdict"], { state: "broken" }>["finding"];
     };

type PermitAnswer =
   | { permit: Permit }
   | { refused: PermitRefusal }
   /** No check that counts has finished; one that did would answer. */
   | { waiting: true };

/** What the SQL reads. */
export interface PermitRequest {
   environmentId: string;
   /** When the version was loaded. */
   loadedAt: Date;
   /** `liveReads` of the query that will run. */
   reads: LiveReads;
   /** Whether the query will run; a compile that only shows its SQL does not. */
   runs: boolean;
}

/**
 * The permit for `request`, or why there is none. A relation outside the
 * contract needs no check. One broken input refuses, whatever another waits
 * for.
 */
export async function askPermit(
   checker: Pick<InputChecker, "beforeQuery">,
   request: PermitRequest,
): Promise<PermitAnswer> {
   const { environmentId, reads, loadedAt, runs } = request;
   const [outside] = reads.outside;
   if (outside) return { refused: { kind: "outside", ...outside } };
   const { inputs } = reads;
   const states = await checker.beforeQuery(
      environmentId,
      inputs,
      loadedAt,
      new Set(runs ? inputs.map(({ name }) => name.connectionName) : []),
   );
   let waiting = false;
   for (const [index, { verdict }] of states.entries()) {
      if (verdict.state === "broken") {
         const { finding } = verdict;
         return { refused: { kind: "input", input: inputs[index], finding } };
      }
      waiting ||= verdict.state === "waiting";
   }
   return waiting ? { waiting } : { permit: {} as Permit };
}
