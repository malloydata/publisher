// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The checker as a step of a build asks it: with a check that begins at the
 * step or later, whatever the age of the last one. A run asks once as it
 * begins, for all that it is to build, and each build again once its SELECT has
 * ended, before it replaces a table, so that no table takes the place of a good
 * one over an input that changed meanwhile.
 */

import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import type { InputChecker, InputState, VersionInput } from "./checker";
import type { PermitRequest } from "./permit";
import { type LiveReads, liveReads, sqlReached } from "./query_reads";
import type { CompiledQuery } from "./refusal";

/**
 * What `askPermit` asks for a step of a build that begins at `now`. An input
 * that the step's check did not reach is `waiting`, however it stood before;
 * a file of the package itself, which its version holds, holds up nothing.
 */
export function checksForBuild(
   checker: Pick<InputChecker, "check" | "noteUse">,
   now: Date,
): Pick<InputChecker, "beforeQuery"> {
   return {
      beforeQuery: async (environmentId, inputs) => {
         for (const { name } of inputs) {
            checker.noteUse(environmentId, name.connectionName);
         }
         const states = await checker.check(environmentId, inputs, now);
         return states.map((state, i) =>
            state.verdict.state === "bound" && !isTold(inputs[i], state, now)
               ? { ...state, verdict: { state: "waiting" } }
               : state,
         );
      },
   };
}

/**
 * What a build's permit is asked for: the live reads of `built`, the form that
 * runs, and the author SQL of `written`, the form its author wrote. A stored
 * table answers for the schema of what it was built from, and not for the SQL
 * of its source, so `built` over a stored table holds too little of that. One
 * form is both where it still holds the definitions of its sources.
 */
export function readsOfBuild(
   {
      built,
      written,
   }: { built: CompiledQuery; written: Parameters<typeof sqlReached>[0] },
   contract: Parameters<typeof liveReads>[1],
   settings: Parameters<typeof liveReads>[2],
): Pick<PermitRequest, "sql"> & { reads: LiveReads } {
   return {
      reads: liveReads({ ...built, asWritten: written }, contract, settings),
      sql: sqlReached(written),
   };
}

/** Whether `state` is of a check that began at `now` or later, or it needs none. */
const isTold = (
   { name }: VersionInput,
   { checkedAt }: InputState,
   now: Date,
): boolean =>
   name.connectionName === PACKAGE_SANDBOX_CONNECTION ||
   (checkedAt !== undefined && checkedAt >= now);
