// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Who may drop a table a run built, over time: the rules the reclaim
 * executes, as total functions of facts it gathers. A table is dropped only
 * when every rule says nothing still reads it; any doubt keeps it, so each
 * rule's safety direction is "keep". Three rules, the last for an extract's
 * generations:
 *
 * - {@link renameVerdict}: a table a readable name replaced (the run built
 *   its source under a new name or in a new place). Kept until the
 *   replacement is committed and served, and while anything may still read
 *   the old name; an author's own `name=` is never dropped.
 * - {@link dropVerdict}: a table a run being given back named. Kept while a
 *   committed run names it, there or (by its table segment) anywhere.
 * - {@link generationKept}: an extract's generation, which its entry's
 *   `extract` names, or its table's name for a target a run recorded
 *   writing without an entry ({@link isExtractGeneration}).
 *   Its claim is its address's head row in the destination's catalog, taken
 *   in the generation's own transaction, and its owner is the build that
 *   committed it under its tagged snapshot (run/extract_catalog.ts); neither
 *   is a run-store claim or an ownership mark. It is given back with its
 *   version, or once superseded on its serving line
 *   ({@link supersededGenerations}), and then by {@link dropVerdict} as any
 *   table is, its snapshot expired with it unless another run names that
 *   snapshot ({@link droppedGenerationSnapshots}).
 * - {@link supersededGenerations}: which of a serving line's generations a
 *   standalone run that committed and bound may give back: all but the
 *   bound one and the one before it.
 *
 * Pure: the reclaimer gathers the facts (the run store, the serving line)
 * and acts on the verdict (the drop, the record of what it kept).
 */

import { entryGeneration } from "./generation";
import { namesExtractGeneration } from "./extract_generation";
import { recordedTableKey } from "./physical_table";
import {
   entryDestination,
   type KeptTableReason,
   type ManifestEntry,
} from "./types";

/**
 * Why a table a readable name replaced is kept, in the order the rules ask.
 * `author_name` and `may_be_served` are listed as kept tables
 * ({@link KeptTableReason}); the rest are logged only.
 */
export type RenameGuard =
   | "replacement_not_committed"
   | "not_serving_replacement"
   | "not_in_package_records"
   | "still_served"
   | "may_be_served"
   | "still_referenced"
   | "author_name";

/** What the reclaim knows about one replaced table, all of it in memory. */
export interface RenameFacts {
   /** This run committed a table for the source. */
   replacementCommitted: boolean;
   /** The serving line's newest run serves that table, in that place. */
   replacementServed: boolean;
   /** An earlier auto-run of the package built the old table there. */
   builtByPackage: boolean;
   /** A served table at the old place may be the old table. */
   servedThere: boolean;
   /** A served table anywhere shares the old name's table segment. */
   servedByLeaf: boolean;
   /** A committed run off the serving line names the old table segment. */
   referencedElsewhere: boolean;
   /** An active run has claimed a name with the old table segment, to write. */
   claimedByActiveRun: boolean;
   /** The old name carries Publisher's reserved suffix (not an author's). */
   publisherNamed: boolean;
}

/**
 * The guard that keeps a replaced table, or undefined when it may be
 * dropped. A missing destination and the owner's mark are checked later,
 * by the drop.
 */
export function renameVerdict(facts: RenameFacts): RenameGuard | undefined {
   if (!facts.replacementCommitted) return "replacement_not_committed";
   if (!facts.replacementServed) return "not_serving_replacement";
   if (!facts.builtByPackage) return "not_in_package_records";
   if (facts.servedThere) return "still_served";
   if (facts.servedByLeaf) return "may_be_served";
   if (facts.referencedElsewhere || facts.claimedByActiveRun) {
      return "still_referenced";
   }
   if (!facts.publisherNamed) return "author_name";
   return undefined;
}

/**
 * The guards a later run may find passing (its replacement commits, it
 * becomes what is served, the other run naming the table goes): a table kept
 * by one stays recorded, to be decided again.
 */
export function isTransientGuard(guard: RenameGuard): boolean {
   return (
      guard === "replacement_not_committed" ||
      guard === "not_serving_replacement" ||
      guard === "still_referenced"
   );
}

/** The kept-table reason a guard lists the table under, if it lists it. */
export function keptReasonOf(
   guard: RenameGuard,
): Extract<KeptTableReason, "author_name" | "may_be_served"> | undefined {
   return guard === "author_name" || guard === "may_be_served"
      ? guard
      : undefined;
}

/** Why a table a run is giving back stays in place. */
type DropKeep = "still_referenced" | "may_be_served";

/**
 * Whether a table a run is giving back may be dropped, from what committed
 * runs reference: kept when one names it in its place, or names its table
 * segment anywhere (a name does not say where it is: two names for one
 * DuckLake, a DuckDB catalog name). Another package's ownership mark is
 * the drop's own probe.
 */
export function dropVerdict(facts: {
   referencedThere: boolean;
   referencedByLeaf: boolean;
}): DropKeep | "drop" {
   if (facts.referencedThere) return "still_referenced";
   if (facts.referencedByLeaf) return "may_be_served";
   return "drop";
}

/**
 * Whether a manifest entry is an extract's generation: its `extract` says
 * so, or, for a table a run recorded writing (a write target, which carries
 * no `extract`), its name is a generation's. A drop cannot be undone, so a
 * recorded target named as a generation is kept as one.
 */
export function isExtractGeneration(
   entry: Pick<ManifestEntry, "extract" | "physicalTableName">,
): boolean {
   return (
      entry.extract !== undefined ||
      namesExtractGeneration(entry.physicalTableName)
   );
}

/**
 * Whether a later release's ingest filled the table a manifest entry or a
 * recorded write names: its `dlt` says so, a field this release never writes
 * and keeps as stored. No reclaim drops one, since its rows may exist
 * nowhere else.
 */
export function isIngestedTable(
   entry: Pick<ManifestEntry, "physicalTableName">,
): boolean {
   return ((entry as { dlt?: unknown }).dlt ?? null) !== null;
}

/**
 * Whether a reclaim keeps an extract's generation without asking
 * {@link dropVerdict}: every reclaim but the two that decide generations
 * (`decidesGenerations`), an archived or deleted version's own and a
 * serving line's superseded ones ({@link supersededGenerations}). Deleting
 * a run is record-only for an extract, a host's generations are the host's,
 * and an incremental generation's table is an earlier one's.
 */
export function generationKept(facts: {
   decidesGenerations: boolean;
}): boolean {
   return !facts.decidesGenerations;
}

/** One committed standalone run of a serving line, as the retention rule reads it. */
export interface LineRun {
   id: string;
   /** When it committed, in ms. */
   committedAt: number;
   /**
    * Whether its package bound it (its record's `autoLoad: "loaded"`). A run
    * that did not bind never served, so it never starts an older
    * generation's grace. Absent: bound.
    */
   bound?: boolean;
   entries: readonly ManifestEntry[];
}

/**
 * The generation tables of a serving line that a reclaim may give back, once
 * its newest run (`newestId`) has committed and its package has bound it,
 * each with every generation on it (an incremental generation shares its
 * base's table). Per extract address and destination, among the generations
 * the line's runs name:
 *
 * - every generation the newest run names is kept (the bound one), and the
 *   newest one older than the newest of those (the previous one, which a
 *   rollback by deleting the newest run serves); with none named by the
 *   newest run (its extract left the model), the newest one is kept;
 * - a generation is superseded only once the first BOUND run that named a
 *   newer one committed no later than `settledBefore`, so a statement that
 *   began on it before the rebind has ended: a run whose bind failed left
 *   the older generation serving, so its commit starts no grace;
 * - a table is given back only when every generation on it is superseded.
 *
 * A generation with no address or number is kept. What else keeps a table
 * (another run's reference, a loaded copy's binding, a registered manifest)
 * is the reclaim's keep-set, asked after this.
 */
export function supersededGenerations(
   line: readonly LineRun[],
   newestId: string,
   settledBefore: number,
): ManifestEntry[][] {
   interface Seen {
      entry: ManifestEntry;
      generation: number;
      /** The first commit of a bound run naming it; Infinity if none. */
      firstNamedAt: number;
   }
   const newest = line.find((r) => r.id === newestId);
   if (!newest) return [];
   const byAddress = new Map<string, Map<number, Seen>>();
   const tableHolds = new Map<string, { kept: boolean; entries: Seen[] }>();
   const addressOf = (e: ManifestEntry) =>
      e.extract?.address === undefined
         ? undefined
         : JSON.stringify([e.extract.address, entryDestination(e) ?? ""]);
   for (const run of line) {
      for (const entry of run.entries) {
         if (!isExtractGeneration(entry)) continue;
         const table = recordedTableKey(entry);
         const holds = tableHolds.get(table) ?? { kept: false, entries: [] };
         tableHolds.set(table, holds);
         const address = addressOf(entry);
         const generation = entryGeneration(entry);
         if (address === undefined || generation === undefined) {
            holds.kept = true;
            continue;
         }
         const gens = byAddress.get(address) ?? new Map<number, Seen>();
         byAddress.set(address, gens);
         const seen = gens.get(generation);
         const namedAt = run.bound === false ? Infinity : run.committedAt;
         if (!seen) {
            const s = { entry, generation, firstNamedAt: namedAt };
            gens.set(generation, s);
            holds.entries.push(s);
         } else if (namedAt < seen.firstNamedAt) {
            seen.firstNamedAt = namedAt;
         }
      }
   }
   const keptGenerations = new Set<Seen>();
   for (const [address, gens] of byAddress) {
      const bound = newest.entries
         .filter((e) => addressOf(e) === address)
         .map(entryGeneration)
         .filter((g): g is number => g !== undefined);
      for (const g of bound) keptGenerations.add(gens.get(g)!);
      const ordered = [...gens.values()].sort(
         (a, b) => b.generation - a.generation,
      );
      const top = bound.length > 0 ? Math.max(...bound) : undefined;
      const previous =
         top === undefined
            ? ordered[0]
            : ordered.find((s) => s.generation < top);
      if (previous) keptGenerations.add(previous);
      // When each stopped serving: the first bound commit of a newer one.
      // Walked newest first, carrying the earliest such commit, so the
      // pass is linear in the generations (a long history has thousands).
      let supersededAt = Infinity;
      for (const s of ordered) {
         if (!(supersededAt <= settledBefore)) keptGenerations.add(s);
         supersededAt = Math.min(supersededAt, s.firstNamedAt);
      }
   }
   const out: ManifestEntry[][] = [];
   for (const holds of tableHolds.values()) {
      if (holds.kept || holds.entries.length === 0) continue;
      if (holds.entries.some((s) => keptGenerations.has(s))) continue;
      out.push(
         holds.entries
            .sort((a, b) => a.generation - b.generation)
            .map((s) => s.entry),
      );
   }
   return out;
}

/**
 * The snapshots of the generations a reclaim dropped (`dropped`), by
 * destination, less each one a run's entries in `others` still name: a drop
 * alone frees no files, and a snapshot another run names stays readable.
 */
export function droppedGenerationSnapshots(
   dropped: readonly ManifestEntry[],
   others: readonly (readonly ManifestEntry[])[],
): { byDestination: Map<string, number[]>; keep: Set<number> } {
   const keep = new Set<number>();
   for (const entries of others) {
      for (const e of entries) {
         if (typeof e.extract?.snapshot === "number") {
            keep.add(e.extract.snapshot);
         }
      }
   }
   const byDestination = new Map<string, number[]>();
   for (const e of dropped) {
      const snapshot = e.extract?.snapshot;
      const destination = entryDestination(e);
      if (!destination || typeof snapshot !== "number") continue;
      const list = byDestination.get(destination) ?? [];
      list.push(snapshot);
      byDestination.set(destination, list);
   }
   return { byDestination, keep };
}
