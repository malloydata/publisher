// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which models a version needs to answer from the stored tables bound to it, each
 * with its key: one for each model file over the tables its sources read (a
 * second one where a table stores several joins, each its own block of rows), and
 * one for each rollup, stored view and stored query in each file that reaches it.
 *
 * It reads no model and writes no text, so a start whose models are all saved
 * compiles nothing. No model holds a table's real name: a build that only renames
 * its table changes no key.
 */

import { compiledModelKey } from "../address/compiled_model_key";
import { WRITTEN_OUTPUT } from "../address/compiler_output";
import type { BoundVersion } from "./bind_version";
import { heldReadBinding, type Binding } from "./domain/binding";
import type { Leg } from "./domain/vocabulary";
import { pairPathsOf, type MaterializePlan } from "./domain/table_plans";
import type { PlannedTable } from "./serve/query_path";
import type { StoredTables } from "./plan/stored_tables";

/** The stored table that a small model reads. */
interface SmallModelTable {
   /** Of the source that is built. */
   sourceID: string;
   /** Its stored columns that no read gives as declared. */
   leftOut?: readonly string[];
   /** Set where the table was altered outside its build, which reads it by these types. */
   binding?: Binding;
   /** With `binding`: the columns as the source declares them. */
   columns?: PlannedTable["columns"];
}

/** A model to be compiled from a model file. Plain data. Each binding's `tablePath` is its handle. */
export type WrittenModel = {
   key: string;
   /** The model file's, and the key of its save. */
   modelPath: string;
   baseKey: string;
} & (
   | {
        kind: "form";
        bindings: Binding[];
        /** By the sourceID that is built. */
        plans: Record<string, MaterializePlan>;
        block: number;
     }
   | { kind: Exclude<Leg, "served">; table: SmallModelTable }
);

/** `files`: the version's model files that have a save. */
export function writtenModelsOf(
   files: readonly { path: string; key: string }[],
   { reached, readers }: Pick<StoredTables, "reached" | "readers">,
   { plan, snapshot }: Pick<BoundVersion, "plan" | "snapshot">,
): WrittenModel[] {
   if (!plan) return [];
   return files.flatMap(({ path: modelPath, key: baseKey }) => {
      const at = { modelPath, baseKey };
      const reads = new Set(reached[modelPath]);
      const bindings = snapshot.bindings.filter(
         ({ kind, sourceIDs = [] }) =>
            (kind === "persist" || kind === "materialize") &&
            sourceIDs.some(
               (id) =>
                  reads.has(id) ||
                  reads.has(plan.materializePlans[id]?.sourceID ?? ""),
            ),
      );
      const tables = new Set(
         readers.flatMap((reader) =>
            reader.modelPath === modelPath ? reader.tables : [],
         ),
      );
      return [
         ...formsOf(at, bindings, plan.materializePlans),
         ...[...tables].flatMap((id) => smallModelOf(at, id, plan, snapshot)),
      ];
   });
}

/**
 * `written` without each model that was compiled on a passed key check of a table at
 * `addresses`: it counts through that table's inlined join.
 */
export const withoutThoseOnKeysOf = (
   written: readonly WrittenModel[],
   addresses: ReadonlySet<string>,
): WrittenModel[] =>
   written.filter(
      (model) =>
         model.kind !== "form" ||
         !model.bindings.some(
            ({ virtualHandle, primaryKeys = {} }) =>
               addresses.has(virtualHandle) &&
               Object.values(primaryKeys).includes(true),
         ),
   );

type Base = Pick<WrittenModel, "modelPath" | "baseKey">;

function formsOf(
   base: Base,
   bound: readonly Binding[],
   materializePlans: Readonly<Record<string, MaterializePlan>>,
): WrittenModel[] {
   if (bound.length === 0) return [];
   const bindings = bound.map(byHandle);
   const plansOf = ({ sourceIDs = [] }: Binding) =>
      Object.fromEntries(
         sourceIDs.flatMap((id) =>
            materializePlans[id] ? [[id, materializePlans[id]]] : [],
         ),
      );
   const plans: Record<string, MaterializePlan> = Object.assign(
      {},
      ...bindings.map(plansOf),
   );
   const blocks = Math.max(
      1,
      ...Object.values(plans).map((plan) => pairPathsOf(plan).length),
   );
   const storedTables = bindings.map((binding) => ({
      ...binding,
      plans: plansOf(binding),
   }));
   return Array.from({ length: blocks }, (_, block) => ({
      ...base,
      kind: "form",
      key: keyOf("form", base, storedTables, block),
      bindings,
      plans,
      block,
   }));
}

function smallModelOf(
   base: Base,
   sourceID: string,
   {
      plan,
      persistedViews,
      persistedQueries,
   }: NonNullable<BoundVersion["plan"]>,
   { entries }: BoundVersion["snapshot"],
): WrittenModel[] {
   const planned = plan?.sources?.[sourceID];
   const entry = planned && entries[planned.sourceEntityId];
   if (!entry) return [];
   const kind =
      sourceID in persistedViews
         ? "view"
         : sourceID in persistedQueries
           ? "query"
           : "rollup";
   const held = heldReadBinding(kind, planned.sourceEntityId, entry);
   const table: SmallModelTable = {
      sourceID,
      ...(entry.leftOutColumns?.length && { leftOut: entry.leftOutColumns }),
      ...(held && {
         binding: byHandle(held),
         columns: planned.columns as PlannedTable["columns"],
      }),
   };
   return [{ ...base, kind, key: keyOf(kind, base, [table], 0), table }];
}

const byHandle = (binding: Binding): Binding => ({
   ...binding,
   tablePath: binding.virtualHandle,
});

function keyOf(
   kind: WrittenModel["kind"],
   { baseKey }: Base,
   storedTables: object[],
   block: number,
): string {
   return compiledModelKey({
      kind,
      baseKey,
      storedTables,
      block,
      compilerOutput: WRITTEN_OUTPUT,
   });
}
