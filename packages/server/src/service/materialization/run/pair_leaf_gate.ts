// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The build-time gate of a persisted view or named query, or an extension
 * table, planned over a `#(materialize)` pair table with its join put back
 * (text/pair_reroot.ts):
 * the re-root counts and sums each level of the path by that level's key, so
 * the build relies on the leaf's key being unique and never null on the leaf
 * source's rows. The build writing the pair table runs that check and
 * records it in the table's contract (`ColumnContract.keys`); a build over the
 * table reads the record and is refused (`schema_incompatible`) when a check
 * failed or is not recorded, never built from raw instead.
 */

import type { ManifestEntry } from "../domain/types";
import type { TablePlan } from "../domain/table_plans";
import { SchemaIncompatibleError } from "../../../errors";
import { pairLeafCheckFailure, parseContract } from "../domain/column_contract";

/**
 * Why `downstream` must not build over its pair-table upstream `upstream`,
 * whose current entry is `entry`, given the leaf checks it relies on
 * (`OverStoredBase.pairLeafKeys`, or an extension's `ChainMode.pair`), or
 * undefined when every one passed. Also read at plan, over the upstream's
 * bound contract, so a failure the bind already holds refuses the
 * extension there rather than failing its build again.
 */
export function pairLeafRefusal(
   downstream: string,
   upstream: string,
   leafKeys: readonly string[],
   entry: ManifestEntry | undefined,
): string | undefined {
   if (leafKeys.length === 0) return undefined;
   const what = pairLeafCheckFailure(parseContract(entry?.contract), leafKeys);
   if (what === undefined) return undefined;
   return (
      `'${downstream}' was not built over its upstream '${upstream}''s pair ` +
      `table: the leaf key check of its inlined join_many, which a build over ` +
      `that table relies on, ${what} when the table was built. It is never ` +
      `built from raw instead; it builds once the upstream's table records ` +
      `the check passed.`
   );
}

/** {@link pairLeafRefusal}, thrown as the SourceFailure `schema_incompatible`. */
export function assertPairLeafKeysPassed(
   ...args: Parameters<typeof pairLeafRefusal>
): void {
   const why = pairLeafRefusal(...args);
   if (why !== undefined) throw new SchemaIncompatibleError(why);
}

/** One pair table a build reads with its join put back. */
export interface PairLeafReliance {
   /** The pair table's source, when the plan names it. */
   sourceID: string | undefined;
   /** Its name, as a refusal gives it. */
   name: string;
   /** The leaf key checks the build relies on. */
   leafKeys: readonly string[];
   /** An extension's parent (`buildsOver`), rather than an upstream re-rooted. */
   parent: boolean;
}

/**
 * The pair tables the build of the table planned at `sourceID` reads with
 * the join put back, each with the leaf key checks it relies on: a view or
 * query compiled over one (`OverStoredBase.pairLeafKeys`), and an extension
 * table over a pair parent (`buildsOver.mode.pair`). The run refuses the
 * build unless each one's entry records its checks passed
 * ({@link pairLeafRefusal}), and a simulated build leaves the table out on
 * the same answer.
 */
export function pairLeafReliance(
   tables: Readonly<Record<string, TablePlan>>,
   sourceID: string,
): PairLeafReliance[] {
   const table = tables[sourceID];
   const out: PairLeafReliance[] = [];
   const over = table?.kind === "view" ? table.overStoredBase : undefined;
   if (over?.pairLeafKeys) {
      const upstream = over.rerootedSourceID;
      out.push({
         sourceID: upstream,
         name:
            (upstream === undefined
               ? undefined
               : tables[upstream]?.source.name) ??
            upstream ??
            "its upstream",
         leafKeys: over.pairLeafKeys,
         parent: false,
      });
   }
   const parent = table?.materialize?.buildsOver;
   if (parent?.mode.pair) {
      out.push({
         sourceID: parent.sourceID,
         name: parent.sourceName,
         leafKeys: parent.mode.pair.leafKeys,
         parent: true,
      });
   }
   return out;
}
