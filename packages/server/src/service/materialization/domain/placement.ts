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
 * The served copy re-roots a source on one table: of the bindings it may read
 * for that source (fresh ones), the storage table over the database one, as
 * the rollup, persisted view and persisted query legs read a storage binding
 * first (`storageLookupOf`). Whether a `tier` candidate stands beside the
 * others that re-root the same source.
 */
export function servedCopyReadsTier(tier: Tier, others: readonly Tier[]) {
   return tier === "storage" || !others.includes("storage");
}

/**
 * The tier a query reads a planned source's table in, as the serve verdict
 * judges it: a storage binding storing the source decides it
 * (`storageLookupOf`), since a host may place a source with no `storage=` in
 * a storage destination; with none, a declared `storage=` does. The served
 * copy (every source but a rollup, persisted view or persisted query, which
 * read their storage binding through their own leg) reads the storage table
 * while it is fresh ({@link servedCopyReadsTier}), else a fresh database
 * table beside it; and that database table too where its compile dropped
 * the storage one (`servedCopyOnDatabase`).
 */
export function readTier(facts: {
   storageBound: boolean;
   storageFresh: boolean;
   databaseBound: boolean;
   databaseFresh: boolean;
   servedCopy: boolean;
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
   if (!facts.servedCopy) return "storage";
   return (!facts.storageFresh || facts.servedCopyOnDatabase) &&
      facts.databaseFresh
      ? "database"
      : "storage";
}
