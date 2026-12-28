// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The tables a dry run answers for: what a bind would be given had a run built
 * every table of the plan, each column of the type that the plan declares for it.
 * Nothing is built or read, so a type that only a warehouse knows is a guess.
 */

import type { BindFrom } from "./bind_version";
import { storedFieldsOf } from "./serve/bind";
import { predictedTable } from "./simulated_columns";
import { SourceMap } from "./text/source_map";
import type { BuildPlan, ObservedColumns } from "./domain/types";

/** What a build of each of `sourceIDs` that `modelDef` declares writes, by sourceID. */
export function* fieldsStoredIn(
   modelDef: unknown,
   sourceIDs: readonly string[],
): Generator<[string, readonly unknown[]]> {
   const map = SourceMap.of(modelDef);
   for (const sourceID of sourceIDs) {
      const fields = storedFieldsOf(map.node(sourceID)?.def);
      if (fields) yield [sourceID, fields];
   }
}

/** By address, as a bind takes the tables of a simulated build. */
export type PreviewTables = Extract<BindFrom, { from: "runs" }>;

export function previewTablesOf(
   sources: NonNullable<BuildPlan["sources"]>,
   /** The fields that a build of the source writes, by sourceID. */
   fieldsOf: ReadonlyMap<string, readonly unknown[]>,
): PreviewTables {
   const tables: PreviewTables["tables"] = {};
   const predicted = new Map<string, ObservedColumns>();
   for (const [sourceID, source] of Object.entries(sources)) {
      const { sourceEntityId, connectionName, dialect } = source;
      if (!sourceEntityId || !dialect) continue;
      const { entry, observed } = predictedTable({
         dialect,
         fields: fieldsOf.get(sourceID) ?? [],
      });
      tables[sourceEntityId] = {
         tableName: `preview_${sourceEntityId}`,
         connectionName,
         ...entry,
      };
      predicted.set(sourceEntityId, observed);
   }
   return { from: "runs", tables, extracts: {}, predicted };
}
