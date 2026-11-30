// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where a table is built and served: the one tier decision, read by the run
 * (the tier a build takes) and its telemetry, and by the serve verdict.
 * Pure. A `storage=` destination is always written and served from.
 */

import type { Tier } from "./vocabulary";

/**
 * The tier an instruction builds into: its destination's when it names one,
 * else the source's own database.
 */
export function instructionTier(instruction: { destination?: string }): Tier {
   return instruction.destination ? "storage" : "database";
}

/**
 * The tier a stored table is in: its entry's storage destination's when it
 * names one, else its source's own database.
 */
export function entryStorageTier(entry: {
   storageDestinationName?: string | null;
}): Tier {
   return entry.storageDestinationName ? "storage" : "database";
}

/**
 * The served copy re-roots a source on one table: of the bindings it may read
 * for that source (fresh ones), the storage table over the database one, as
 * the rollup, persisted view and persisted query legs read a fresh storage
 * binding first (`storageLookupOf`, `freshTwinReadsDatabase`). Whether a
 * `tier` candidate stands beside the others that re-root the same source.
 */
export function servedCopyReadsTier(tier: Tier, others: readonly Tier[]) {
   return tier === "storage" || !others.includes("storage");
}

/**
 * The tier a query reads a planned source's table in, as the serve verdict
 * judges it: a storage binding storing the source decides it
 * (`storageLookupOf`), since a host may place a source with no `storage=` in
 * a storage destination; with none, a declared `storage=` does. Every leg
 * (the served copy, and a rollup's, persisted view's or persisted query's
 * own) reads the storage table while it is fresh ({@link
 * servedCopyReadsTier}), else a fresh database table beside it
 * ({@link freshTwinReadsDatabase}); the served copy reads that database table
 * too where its compile dropped the storage one (`servedCopyOnDatabase`).
 */
export function readTier(facts: {
   storageBound: boolean;
   storageFresh: boolean;
   databaseBound: boolean;
   databaseFresh: boolean;
   /**
    * The compiled served copy re-rooted the source on its database table
    * alone: it dropped the storage table, and fell back.
    */
   servedCopyOnDatabase?: boolean;
   declaredStorage: boolean;
}): Tier {
   if (!facts.storageBound) {
      return facts.declaredStorage ? "storage" : "database";
   }
   return (!facts.storageFresh || facts.servedCopyOnDatabase) &&
      facts.databaseFresh
      ? "database"
      : "storage";
}

/**
 * Whether a leg that reads its own table (a rollup, persisted view or
 * persisted query) reads the database twin of a storage binding: when the
 * storage table is past its window (and its fallback is not `stale_ok`) and
 * a database table for the same source is fresh, as the served copy does.
 */
export function freshTwinReadsDatabase(
   storage: { state: string } | undefined,
   databaseFresh: boolean,
): boolean {
   return storage?.state === "stale" && databaseFresh;
}
