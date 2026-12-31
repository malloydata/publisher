// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one place a package's whole run history is read without a limit, and
 * the serving-line resolver that reads it.
 *
 * Surface: `readRunHistory`, `runStoreBindingResolverFor`. Invariant: every
 * caller that folds history (what a package serves, which tables a run owns,
 * what a reclaim may drop) reads it here, and nothing else lists runs with no
 * limit (run_history_reads.spec.ts); the folds themselves are
 * domain/serving_line.ts's. What a package serves is read as the one run that
 * says so where the store can answer it (`newestServingRun`), and folded from
 * the history where it cannot. Effects: reads the store, or its kept copy.
 */

import type {
   Materialization,
   MaterializationListOptions,
   ResourceRepository,
} from "../../../storage/DatabaseInterface";
import { contractWithoutPassedKeys } from "../domain/column_contract";
import {
   newestServingEntries,
   type ServingReader,
} from "../domain/serving_line";
import { isActiveRun, type ManifestEntry } from "../domain/types";

/**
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

/**
 * How a loaded package finds, in the store, the tables it serves from (see
 * newestServingEntries). While a run of the package is still active it may
 * be rewriting a table in place, so no key check a contract records as
 * passed is bound then: those tables' joins that need a verdict answer live
 * until a bind after the run ends (the run's own load binds what it found).
 * A check that found its key repeated stays bound: it only ever declines.
 */
export function runStoreBindingResolverFor(
   repository: Pick<
      ResourceRepository,
      "listMaterializations" | "listRunHistory" | "newestServingRun"
   >,
   environmentId: string,
): (
   packageName: string,
   reader: ServingReader,
) => Promise<Record<string, ManifestEntry>> {
   return async (packageName, reader) => {
      const newest = await repository.newestServingRun?.(
         environmentId,
         packageName,
         reader,
      );
      if (newest === null) return {};
      if (newest) {
         const entries = newestServingEntries([newest.run], reader);
         return newest.isAnyActive ? withoutPassedKeyChecks(entries) : entries;
      }
      const runs = await readRunHistory(
         repository,
         environmentId,
         packageName,
         reader.owned !== undefined ? { version: reader.owned } : undefined,
      );
      const entries = newestServingEntries(runs, reader);
      return runs.some((run) => isActiveRun(run.status))
         ? withoutPassedKeyChecks(entries)
         : entries;
   };
}

/** `entries`, each with no passed key check in its contract ({@link contractWithoutPassedKeys}). */
export function withoutPassedKeyChecks(
   entries: Record<string, ManifestEntry>,
): Record<string, ManifestEntry> {
   return Object.fromEntries(
      Object.entries(entries).map(([id, entry]) => [
         id,
         entry.contract === undefined
            ? entry
            : {
                 ...entry,
                 contract: contractWithoutPassedKeys(
                    entry.contract,
                 ) as ManifestEntry["contract"],
              },
      ]),
   );
}
