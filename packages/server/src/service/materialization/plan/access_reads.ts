// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Reads what the access rules of a source compare (`domain/access_reads.ts`). */

import { isSourceDef, type ModelDef, type SourceDef } from "@malloydata/malloy";
import { savedTargetPath } from "../../core/saved_target";
import { AUTHORIZE_ROUTE } from "../../governance/authorize_routes";
import { collectEntryPointGates } from "../../governance/gate_classification";
import {
   declaredGivensReached,
   readPreparedQuery,
   structsHeldBy,
} from "../../model/ir/prepared_query";
import type { AccessReads } from "../domain/access_reads";
import {
   accessTermsOf,
   computedBesideGivens,
   sourceAlone,
   sourceConditions,
} from "../reads/access_terms";
import type { ProbeCompiles } from "../text/string_probes";
import { queryUnderConditions } from "../text/conditions_query";
import type { ReachingSource } from "./string_reads";

/** Undefined: nothing in it decides what a caller may see, nor could. */
export async function accessReadsOf(
   { modelPath, name, source, modelDef, reached }: ReachingSource,
   compiles: ProbeCompiles,
   isProtected: (given: string) => boolean,
): Promise<AccessReads | undefined> {
   if (source.sourceID === undefined) return undefined;
   const view = sourceAlone(source, modelDef);
   const gates = await gatesOf({ name, source, modelDef }, compiles);
   if (gates === undefined) return undefined;
   const rule = accessTermsOf(view, gates, isProtected);
   const unmarked = (source.filterList ?? []).flatMap((condition) => {
      const givens = declaredGivensReached({ query: { condition }, modelDef });
      if (givens.length === 0 || givens.some(isProtected)) return [];
      return computedBesideGivens(condition.e, source, modelDef);
   });
   if (rule === "none" && unmarked.length === 0) return undefined;
   const extracts = extractsRead(source, modelDef);
   return {
      modelPath,
      source: name,
      sourceID: source.sourceID,
      reached: [...reached].sort(),
      ...(extracts.length > 0 && { extracts }),
      ...(rule !== "none" && { rule }),
      ...(unmarked.length > 0 && { unmarked }),
   };
}

/** The sources of a file, by their names there, that may read an extract. */
export function sourcesOverExtracts(
   modelPath: string,
   modelDef: ModelDef,
): ReachingSource[] {
   return Object.keys(modelDef.contents).flatMap((name) => {
      const found = modelDef.contents[name]!;
      if (!isSourceDef(found) || found.sourceID === undefined) return [];
      return extractsRead(found, modelDef).length === 0
         ? []
         : { modelPath, name, source: found, modelDef, reached: new Set([]) };
   });
}

/** The tables that a source reads, at any depth, by such a name as a save gives a target. */
function extractsRead(
   source: SourceDef,
   modelDef: ModelDef,
): NonNullable<AccessReads["extracts"]> {
   const found = structsHeldBy({ query: { source }, modelDef }).flatMap(
      (struct) =>
         struct.type === "table" &&
         struct.tablePath.startsWith(savedTargetPath(""))
            ? [[struct.tablePath, struct.connection] as const]
            : [],
   );
   return [...new Map(found.map((one) => [one.join(), one])).values()]
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
      .map(([table, connectionName]) => ({ connectionName, table }));
}

/** Its gates' compiled conditions. Undefined: they do not compile here, and no query passes them. */
async function gatesOf(
   {
      name,
      source,
      modelDef,
   }: { name: string; source: SourceDef; modelDef: ModelDef },
   { load, mustThrow }: ProbeCompiles,
): Promise<unknown[] | undefined> {
   const gates = collectEntryPointGates(source, modelDef, new Set(), true);
   // A filter of what a source is derived from never stands on a stored table.
   if (gates.some((g) => g.baseHops > 0 && g.route !== AUTHORIZE_ROUTE)) {
      return undefined;
   }
   const conditions = gates.flatMap(({ exprs }) => exprs);
   if (conditions.length === 0) return [];
   try {
      const under = await readPreparedQuery(
         load(queryUnderConditions(name, conditions)),
      );
      return sourceConditions(under).slice(source.filterList?.length ?? 0);
   } catch (error) {
      if (mustThrow?.(error)) throw error;
      return undefined;
   }
}
