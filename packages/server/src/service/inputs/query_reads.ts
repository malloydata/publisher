// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a compiled query reads live, from its compiled form alone: the inputs
 * of its version's contract, and any relation the contract does not hold. It
 * takes everything the query's sources hold, used by the query or not.
 */

import { inputKey, inputOfKey } from "../model/ir/column_reads";
import type { VersionInput } from "./checker";
import type { InputContract, VersionContract } from "./contract";
import { isBefore031 } from "./judge";
import { type CompiledQuery, relationsReached } from "./refusal";

/** What a query reads live, by the contract of its version. */
export interface LiveReads {
   inputs: VersionInput[];
   /** Each relation it reads that is neither an input nor a stored table. */
   outside: { connectionName: string; handle: string }[];
}

interface ReadSettings {
   /** The table a `virtual()` handle is bound to. */
   tableOf(connectionName: string, handle: string): string;
   /** Whether it names a table that Publisher built, which is no input. */
   isStored(connectionName: string, handle: string): boolean;
}

/** What a query is judged by, of its version's contract. */
export type HeldContract = Pick<VersionContract, "capturedBy" | "inputs"> & {
   /** By `inputKey`: what an earlier release did not answer from. */
   refusedBefore?: ReadonlyMap<string, VersionInput["refusedBefore"]>;
};

/** `input` of `contract`, as the checker is asked about it. */
export function versionInput(
   { capturedBy, refusedBefore }: HeldContract,
   input: InputContract,
   settings: Pick<ReadSettings, "tableOf">,
): VersionInput {
   const why = refusedBefore?.get(inputKey(input.connectionName, input.handle));
   return {
      name: nameOf(input, settings),
      contract: input,
      capturedBy,
      ...(why ? { refusedBefore: why } : {}),
   };
}

/** The live reads of `compiled`, by `contract`. */
export function liveReads(
   { query, contents, build, asWritten, inputs = [] }: CompiledQuery,
   contract: HeldContract,
   settings: ReadSettings,
): LiveReads {
   const reached = relationsReached(query, contents, {
      build,
      asWritten,
   });
   // A contract that an earlier release captured may lack what an extract's own
   // query reads: its build runs without a check of that.
   const unchecked = new Set(isBefore031(contract.capturedBy) ? inputs : []);
   for (const key of inputs) reached.add(key);
   const keyOf = (input: InputContract) =>
      inputKey(input.connectionName, input.handle);
   const held = new Set(contract.inputs.map(keyOf));
   return {
      inputs: contract.inputs
         .filter((input) => reached.has(keyOf(input)))
         .map((input) => versionInput(contract, input, settings)),
      outside: [...reached]
         .filter((key) => !held.has(key) && !unchecked.has(key))
         .map(inputOfKey)
         .filter(
            (read) => !settings.isStored(read.connectionName, read.handle),
         ),
   };
}

/** `input` as its database is asked for it. */
export function nameOf(
   { connectionName, handle, kind, selectStr }: InputContract,
   { tableOf }: Pick<ReadSettings, "tableOf">,
): VersionInput["name"] {
   if (kind === "sql") {
      // A contract that is read holds the text of each `.sql()` input.
      return { connectionName, kind, asked: selectStr as string };
   }
   return {
      connectionName,
      kind: "table",
      asked: kind === "virtual" ? tableOf(connectionName, handle) : handle,
   };
}
