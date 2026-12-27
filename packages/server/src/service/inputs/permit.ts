// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The permit: leave to run SQL that reads live inputs, asked for before a
 * query, a SQL text or a step of a build runs, and never kept.
 *
 * Ask only once the access rules have admitted the caller: an answer other
 * than a permit says something of the data, and asking may start a check.
 */

import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import type { InputChecker, InputState, VersionInput } from "./checker";
import type { AsRead } from "./columns_read";
import type { Permit, Unread } from "./permit_proof";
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

export type PermitAnswer =
   /** `checkedAt`: the oldest check behind it, when that one is overdue. */
   | { permit: Permit; checkedAt?: Date }
   | { refused: PermitRefusal }
   /** No check that counts has finished; one that did would answer. */
   | { waiting: true; unread?: Unread };

/** What the SQL reads. */
export interface PermitRequest {
   environmentId: string;
   /** When the version was loaded. */
   loadedAt: Date;
   /** `liveReads` of the query that will run. */
   reads: LiveReads;
   /** Whether the query will run; a compile that only shows its SQL does not. */
   runs: boolean;
   /** Whether a broken input is reported only, and refuses nothing. */
   reportsBreaks?: boolean;
   /**
    * What the query reads of an input, asked once one is broken by its columns:
    * the inputs are judged again by those alone, for the finding names what has
    * changed and not whether the others are known. Absent: every column.
    */
   asRead?: () => Promise<AsRead>;
}

const isBrokenByColumns = ({ verdict }: InputState): boolean =>
   verdict.state === "broken" && verdict.finding.kind === "columns";

/**
 * The permit for `request`, or why there is none. A relation outside the
 * contract needs no check. One broken input refuses, whatever another waits
 * for.
 */
export async function askPermit(
   checker: Pick<InputChecker, "beforeQuery"> &
      Partial<Pick<InputChecker, "states">>,
   request: PermitRequest,
): Promise<PermitAnswer> {
   const { environmentId, reads, loadedAt, runs, reportsBreaks, asRead } =
      request;
   const [outside] = reads.outside;
   if (outside) return { refused: { kind: "outside", ...outside } };
   let { inputs } = reads;
   let isNarrow = false;
   const narrow = async (states: readonly InputState[]) => {
      if (isNarrow || !asRead || reportsBreaks) return false;
      if (!states.some(isBrokenByColumns)) return false;
      const of = await asRead();
      inputs = inputs.map((one) => ({ ...one, contract: of(one.contract) }));
      return (isNarrow = true);
   };
   const check = () =>
      checker.beforeQuery(
         environmentId,
         inputs,
         loadedAt,
         new Set(runs ? inputs.map(({ name }) => name.connectionName) : []),
      );
   // Before the check, so that a change which the query does not read makes it wait for none.
   await narrow(checker.states?.(environmentId, inputs) ?? []);
   let states = await check();
   if (await narrow(states)) states = await check();
   let waiting = false;
   let unread: Unread | undefined;
   let oldest: Date | undefined;
   for (const [index, state] of states.entries()) {
      const { verdict, unfinished, overdue, checkedAt } = state;
      if (verdict.state === "broken" && !reportsBreaks) {
         const { finding } = verdict;
         return { refused: { kind: "input", input: inputs[index], finding } };
      }
      if (overdue && checkedAt && !(oldest && oldest <= checkedAt)) {
         oldest = checkedAt;
      }
      if (verdict.state !== "waiting") continue;
      waiting = true;
      if (unfinished === undefined) continue;
      const { connectionName } = inputs[index].name;
      unread ??=
         connectionName === PACKAGE_SANDBOX_CONNECTION ? "file" : "input";
   }
   if (!waiting) {
      return {
         permit: {} as Permit,
         ...(oldest ? { checkedAt: oldest } : {}),
      };
   }
   return { waiting: true, ...(unread ? { unread } : {}) };
}
