// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type {
   Materialization,
   MaterializationListOptions,
   ResourceRepository,
} from "../../storage/DatabaseInterface";

/**
 * The one place a package's whole run history is read without a limit.
 *
 * Surface: `readRunHistory`. Invariant: every caller that folds history (what
 * a package serves, which tables a run owns, what a reclaim may drop) reads it
 * here, and nothing else lists runs with no limit (run_history_reads.spec.ts).
 * Effects: reads the store, or its kept copy.
 *
 * A slot's whole run history, newest first: what every caller that folds
 * history reads (what a package serves, which tables a run owns, what a
 * reclaim may drop). The store keeps one copy per slot until a write that can
 * change it (`listRunHistory`), so a burst of loads, commits and scans reads
 * the store once. A store with no such copy is read in full, as before.
 *
 * This is the one place the whole list is read without a limit: the list route
 * and every other reader take a page (a spec holds the line,
 * run_history_reads.spec.ts).
 */
export async function readRunHistory(
   repository: Pick<
      ResourceRepository,
      "listMaterializations" | "listRunHistory"
   >,
   environmentId: string,
   packageName: string,
   options?: Pick<MaterializationListOptions, "version" | "includeUnversioned">,
): Promise<Materialization[]> {
   if (repository.listRunHistory) {
      return repository.listRunHistory(environmentId, packageName, options);
   }
   return repository.listMaterializations(environmentId, packageName, options);
}
