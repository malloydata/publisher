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
import type { AuthorSqlFact } from "../model/author_sql_facts";
import type { AuthorSqlInventory } from "../model/author_sql_inventory";
import type { InputChecker, InputState, VersionInput } from "./checker";
import type { AsRead } from "./columns_read";
import {
   type ConnectionScopes,
   forbiddenSqlRefusal,
} from "./forbidden_schemas";
import type { Permit, Unread } from "./permit_proof";
import { refusesAlways } from "./policy";
import type { LiveReads } from "./query_reads";

/** Why SQL may not run. Its facts are the operator's; what a caller hears is made from them. */
type PermitRefusal =
   /** `detail` names the schemas and tables. */
   | { kind: "sql"; detail: string }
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
   reads: Omit<LiveReads, "reached">;
   /** The author SQL reached (`sqlReached`). */
   sql: AuthorSqlInventory["byConnection"];
   /**
    * Every fact of the author SQL of the model file: one that is missing may
    * be of the whole file, which `sql` does not show.
    */
   facts: readonly AuthorSqlFact[];
   /** Of each connection in `sql` and `facts`, by the settings of the moment it is called. */
   scopes: () => ConnectionScopes | Promise<ConnectionScopes>;
   /**
    * What it reaches that the connections no longer fit, by the settings of the moment it
    * is called. It refuses whatever is only reported. `waiting`: the dialect of one of
    * them is not known, which {@link learnDialects} opens it for.
    */
   misfit?: () =>
      | Extract<PermitRefusal, { kind: "input" }>
      | "waiting"
      | undefined;
   learnDialects?: () => Promise<void>;
   /** Whether the query will run; a compile that only shows its SQL does not. */
   runs: boolean;
   /** Whether a broken input is reported only, but for one that {@link refusesAlways}. */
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
 * The permit for `request`, or why there is none. The settings are asked
 * first, since they need no check, as a relation outside the contract needs
 * none. One broken input refuses, whatever another waits for.
 */
export async function askPermit(
   checker: Pick<InputChecker, "beforeQuery"> &
      Partial<Pick<InputChecker, "states">>,
   request: PermitRequest,
): Promise<PermitAnswer> {
   const { environmentId, reads, loadedAt, sql, facts, scopes, runs } = request;
   const { reportsBreaks, asRead, misfit, learnDialects } = request;
   const unfit = (): PermitAnswer | undefined => {
      const refused = misfit?.();
      if (refused !== "waiting") return refused && { refused };
      // SQL that is only shown is sent to no database.
      return runs ? { waiting: true, unread: "input" } : undefined;
   };
   const forbidden = async (): Promise<PermitAnswer | undefined> => {
      // First, since it seldom opens a connection.
      if (runs && misfit?.() === "waiting") await learnDialects?.();
      const first = unfit();
      if (first) return first;
      const why = await forbiddenSqlRefusal(facts, sql, await scopes());
      // An edit can come while the connections open.
      if (!why) return unfit();
      return "away" in why
         ? { waiting: true, unread: "input" }
         : { refused: { kind: "sql", detail: why.refused } };
   };
   const before = await forbidden();
   if (before) return before;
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
      if (
         verdict.state === "broken" &&
         (!reportsBreaks || refusesAlways(verdict.finding))
      ) {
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
   // An edit made while the check ran counts too.
   const after = await forbidden();
   if (after) return after;
   if (!waiting) {
      return {
         permit: {} as Permit,
         ...(oldest ? { checkedAt: oldest } : {}),
      };
   }
   return { waiting: true, ...(unread ? { unread } : {}) };
}
