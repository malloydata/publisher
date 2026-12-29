// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The key checks that a run's builds run, gathered model by model as its plan is
 * collected, then compiled to SQL text on the plan of each rollup. Only a plan for a
 * run asks for them: no load reads any.
 *
 * The load worker runs this: import nothing that opens a database.
 */

import type { ModelMaterializer } from "@malloydata/malloy";
import { modelDefOf, primaryKeyOf } from "../../model/ir/compiled_model";
import type { SourceJoin } from "../../model/ir/source_graph";
import type { KeyCheckCompiler } from "../domain/key_check";
import type { RollupVariantPlan } from "../domain/table_plans";
import { reachableSourceIDs, SourceMap } from "../text/source_map";
import type { BuildPlanParts } from "./build_plan";
import {
   compileGrainJoinKeyChecks,
   compileParentKeyChecks,
   parentKeyCheckCompiler,
   type GrainJoinKeySource,
} from "./rollup_compile";
import {
   joinOneKey,
   joinOneKeysOf,
   joinedKeyNeedsOf,
   parentKeyNeedsOf,
   type JoinedKeyNeed,
   type ParentKeyNeed,
} from "./rollup_plan";

/**
 * What a run's key checks read of the package, gathered model by model as its
 * plan is collected ({@link compileRunKeyChecks}).
 */
export interface KeyCheckInputs {
   joinOneKeys: Set<string>;
   /** Every source keyed on its primary key by a join, with its model's compiler. */
   parentKeyNeeds: {
      need: ParentKeyNeed;
      compile: (text: string) => Promise<string>;
   }[];
   /** Every source a join reaches on a column other than its primary key. */
   joinedKeyNeeds: {
      need: JoinedKeyNeed;
      compile: (text: string) => Promise<string>;
   }[];
   primaryKeys: Map<string, string>;
   /** Every declaration's joins, by sourceID, as the first model declaring it has them. */
   joins: Map<string, SourceJoin[]>;
   /** Every named source, with its first naming model's compiler: what a grain join key check reads. */
   namedSources: Map<string, GrainJoinKeySource>;
   /** Each `#(materialize)` uniqueness check's compiler over a run's manifest. */
   keyCheckCompilers: Map<string, KeyCheckCompiler>;
}

export function emptyKeyCheckInputs(): KeyCheckInputs {
   return {
      joinOneKeys: new Set(),
      parentKeyNeeds: [],
      joinedKeyNeeds: [],
      primaryKeys: new Map(),
      joins: new Map(),
      namedSources: new Map(),
      keyCheckCompilers: new Map(),
   };
}

export function addKeyCheckInputs(
   into: KeyCheckInputs,
   malloyModel: Parameters<typeof modelDefOf>[0],
   materializer: ModelMaterializer,
): void {
   const modelDef = modelDefOf(malloyModel);
   const map = SourceMap.of(modelDef);
   const compile = parentKeyCheckCompiler(materializer);
   for (const key of joinOneKeysOf(map)) into.joinOneKeys.add(key);
   for (const node of map.nodes()) {
      const key = primaryKeyOf(node.def);
      if (key !== undefined && !into.primaryKeys.has(node.sourceID)) {
         into.primaryKeys.set(node.sourceID, key);
      }
      if (!into.joins.has(node.sourceID)) {
         into.joins.set(node.sourceID, map.joinsOf(node.sourceID));
      }
      if (node.name !== undefined && !into.namedSources.has(node.sourceID)) {
         const connection = (node.def as { connection?: unknown }).connection;
         into.namedSources.set(node.sourceID, {
            name: node.name,
            connectionName:
               typeof connection === "string" ? connection : undefined,
            reads: () => reachableSourceIDs([node.def], modelDef),
            declaration: node.def,
            compile,
         });
      }
   }
   for (const need of parentKeyNeedsOf(map)) {
      into.parentKeyNeeds.push({
         need,
         compile,
      });
   }
   for (const need of joinedKeyNeedsOf(map)) {
      into.joinedKeyNeeds.push({
         need,
         compile,
      });
   }
}

/**
 * The key checks a run's builds run, set on the collected `parts`: a rollup
 * key check no join_one of the package reads is dropped (it would scan the
 * base for nothing), a query source read through a join_many keyed on its
 * primary key, a rollup's base reached by a join on another column, and the
 * key of each join_one a rollup's grain reads, are checked by the rollup's
 * build. Compiles queries, so only a run's plan pays for it: no load reads
 * any of it.
 */
export async function compileRunKeyChecks(
   parts: Pick<BuildPlanParts, "tables">,
   inputs: KeyCheckInputs,
): Promise<void> {
   const rollupPlans = Object.values(parts.tables).flatMap((table) =>
      table.rollup ? [table.rollup as RollupVariantPlan] : [],
   );
   for (const rollup of rollupPlans) {
      if (
         rollup.keyCheck &&
         !inputs.joinOneKeys.has(
            joinOneKey(rollup.baseSourceID, rollup.keyCheck.keyColumn),
         )
      ) {
         delete rollup.keyCheck;
      }
   }
   await compileParentKeyChecks(
      rollupPlans,
      inputs.parentKeyNeeds,
      inputs.joinedKeyNeeds,
   );
   await compileGrainJoinKeyChecks(
      rollupPlans,
      (sourceID) => inputs.joins.get(sourceID) ?? [],
      (sourceID) => inputs.namedSources.get(sourceID),
      new Set(
         Object.keys(parts.tables).filter(
            (sourceID) => !parts.tables[sourceID].rollup,
         ),
      ),
   );
}
