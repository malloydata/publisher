// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a new capture of a version, captured in part before, takes from the kept part,
 * and whether it replaces that part. What it could not read now is as the part has it:
 * a short fault of a database takes away no file that answers, and no stored table.
 */

import { readKey, inputKey } from "../model/ir/column_reads";
import { upstreamTableKey } from "../materialization/domain/upstream_schemas";
import { askedFor, type MissingInput, tableTypes } from "../inputs/capture";
import type { keptPart } from "../inputs/capture_requests";
import type { InputContract, VersionContract } from "../inputs/contract";
import { newlyMissing } from "../inputs/missing_inputs";
import {
   connectionsLacked,
   type VersionCapture,
} from "../compile/saves/version_capture";
import type { VersionFile } from "../compile/saves/version_file";
import type { captureSaves } from "./capture_saves";

type Part = NonNullable<ReturnType<typeof keptPart>>;
type Made = Exclude<
   Awaited<ReturnType<typeof captureSaves>>,
   { refused: unknown }
>;

/**
 * What `made` read, with each input that it could not read, or not the types of, as
 * `part` has it: whole, since the two readings may be of two shapes. Undefined where
 * `part` has none of them, or read them through another connection.
 */
export function withKeptReadings(
   part: Part,
   {
      captured: { known, missing },
      connections,
   }: Pick<Made, "captured" | "connections">,
): VersionContract | undefined {
   // The rule of 0.30.x for an address takes other types than that of a later release.
   if (part.contract.needsTypes !== known.needsTypes) return undefined;
   const isSameConnection = (name: string) =>
      // A release before 0.33.0 did not keep them.
      !part.connections || part.connections[name] === connections[name];
   const kept = part.contract.inputs.filter(
      (input) =>
         isSameConnection(input.connectionName) &&
         missing.some(
            (each) =>
               isOf(each, input) &&
               !each.isForbidden &&
               !each.unnamed &&
               (each.lacks === "schema" || hasTypes(part.contract, input)),
         ),
   );
   if (kept.length === 0) return undefined;
   const keys = new Set(kept.map(keyOf));
   const typed = new Set(kept.map(typesKeyOf));
   const types = (of: VersionContract, isKept: boolean) =>
      Object.entries(of.upstreamSchemas ?? {}).filter(
         ([key]) => typed.has(key) === isKept,
      );
   return {
      ...known,
      inputs: [
         ...known.inputs.filter((input) => !keys.has(keyOf(input))),
         ...kept,
      ],
      upstreamSchemas: Object.fromEntries([
         ...types(known, false),
         ...types(part.contract, true),
      ]),
   };
}

/** What two captures lack: `again` was over `contract`, and so asked for nothing of it. */
export function missingOfBoth(
   first: readonly MissingInput[],
   again: readonly MissingInput[],
   { inputs }: VersionContract,
): MissingInput[] {
   const all = new Map(again.map((each) => [missingKey(each), each]));
   for (const each of first) {
      if (inputs.some((input) => isOf(each, input))) {
         all.set(missingKey(each), each);
      }
   }
   return [...all].sort(([a], [b]) => (a < b ? -1 : 1)).map(([, each]) => each);
}

/**
 * Whether `made` takes the place of what answers `now`: it answers all of that, and
 * another file, or it lacks less. So does one that found another connection than `part`:
 * opened since, or with other settings. Any other stays out of the store too: a table
 * that only changed is refused by the contract, as it is with a whole one.
 */
export function answersMore(
   {
      captured: { saves, missing },
      connections,
   }: Pick<Made, "captured" | "connections">,
   now: { files: VersionFile["files"]; missing: readonly MissingInput[] },
   part: Part | undefined,
): boolean {
   const saved = new Set(savedIn({ saves }));
   const answering = now.files.filter(({ state }) => state === "saved");
   if (answering.some(({ path }) => !saved.has(path))) return false;
   const unopened = connectionsLacked(saves.made);
   return (
      saved.size > answering.length ||
      connectionsLacked(now.files).some((name) => !unopened.includes(name)) ||
      part?.contract.inputs.some(
         ({ connectionName: name }) =>
            part.connections && part.connections[name] !== connections[name],
      ) ||
      (missing.length < now.missing.length &&
         newlyMissing(missing, now.missing).length === 0)
   );
}

const isOf = (
   { connectionName, kind, asked }: MissingInput,
   input: InputContract,
): boolean =>
   connectionName === input.connectionName &&
   (kind === "table") === (input.kind === "table") &&
   askedFor(input).includes(asked);

const missingKey = ({ connectionName, kind, asked }: MissingInput) =>
   readKey(connectionName, kind, asked);
const keyOf = ({ connectionName, handle }: InputContract) =>
   inputKey(connectionName, handle);
const tableOf = ({ connectionName, handle }: InputContract) => ({
   connectionName,
   table: handle,
});
const typesKeyOf = (input: InputContract) => upstreamTableKey(tableOf(input));

const hasTypes = (contract: VersionContract, input: InputContract): boolean =>
   input.kind === "table"
      ? !(
           "reason" in
           tableTypes(contract.upstreamSchemas ?? {}, tableOf(input))
        )
      : input.columns.some((c) => "nativeType" in c || "nativeText" in c);

/** The model files that answer. */
export const savedIn = ({ saves }: Pick<VersionCapture, "saves">): string[] =>
   saves.made.flatMap(({ path, state }) => (state === "saved" ? [path] : []));
