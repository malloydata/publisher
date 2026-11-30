// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What one planned table's definition reads ({@link TableReads}): the
 * structural read set, walked once per compiled source and read by every
 * plan edge that narrows or adds to Malloy's own targets.
 *
 * It is structural, so it over-reports: Malloy prunes a join no field of the
 * build uses. The build SQL (`buildReadsTable`) stays the authority for
 * whether a build actually reads a table.
 *
 * Pure.
 */

import type { PersistSource } from "@malloydata/malloy";
import {
   plannedModelDefOf,
   sourceDefOf,
} from "../../governance/ir/compiled_model";
import { reachableSourceIDs } from "../text/source_map";

/** What a planned table's definition reads. */
interface TableReads {
   /**
    * Every sourceID its definition reaches ({@link reachableSourceIDs}), or
    * undefined when the definition cannot be read.
    */
   readonly reached: ReadonlySet<string> | undefined;
}

/** Each compiled source's reads: a compiled source never changes. */
const readsBySource = new WeakMap<PersistSource, TableReads>();

/** {@link TableReads} of `source`, walked on first use. */
export function tableReadsOf(source: PersistSource): TableReads {
   let reads = readsBySource.get(source);
   if (!reads) {
      reads = { reached: reachedBy(source) };
      readsBySource.set(source, reads);
   }
   return reads;
}

function reachedBy(source: PersistSource): Set<string> | undefined {
   try {
      const def = sourceDefOf(source as unknown as { _sourceDef: unknown });
      if (def === undefined || def === null) return undefined;
      return reachableSourceIDs(
         [def],
         plannedModelDefOf(source as { _model?: { _modelDef?: unknown } }),
      );
   } catch {
      return undefined;
   }
}
