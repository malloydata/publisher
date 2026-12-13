// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A standalone run's freshness facts: the declared `freshness.window`,
 * `freshness.fallback` and `freshness.max` of each table's sources, every
 * kind's (an extract's included: materialization architecture, divergence
 * 5), stamped on the entries of the
 * manifest it commits, with the instant the table's data is as of, so the
 * serve path ages the table exactly as it ages one a host's manifest
 * describes (domain/freshness.ts).
 *
 * Who declares: a standalone run is the only party that does, so it stamps
 * every entry from the declarations as they are now (a carried table keeps
 * its anchor and takes the current window). A host-orchestrated run stamps
 * no window or fallback: its host distributes the manifest it binds,
 * freshness included, and that manifest is bound as the host wrote it. Every
 * run stamps each database entry it builds with `dataAsOf` (its run's start,
 * or the oldest anchor of a stored table it read), since an extract's age is
 * measured from its stored upstreams' (docs/extracts.md).
 *
 * Pure: the caller passes the plan, the entries and the instant.
 */

import {
   declaredFreshnessFacts,
   freshnessOf,
   stampFreshnessFallback,
   stampFreshnessMax,
   type DeclaredFreshness,
   type DeclaredFreshnessFacts,
} from "../domain/freshness";
import type { BuildPlan, ManifestEntry } from "../domain/types";
import type { PlannedExtract } from "../domain/extract_generation";
import { EXTRACT_FALLBACK } from "../domain/never_live";

/** What stamping a run's entries reads from its build plan. */
interface DeclaredFreshnessIndex {
   /** The declared facts of the table at a content address, if any. */
   factsAt(sourceEntityId: string): DeclaredFreshnessFacts | undefined;
   /** The content addresses a table at `sourceEntityId` is built from. */
   upstreamsOf(sourceEntityId: string): readonly string[];
}

/**
 * The declared freshness of every planned table, by content address: the
 * plan sources sharing one table combine as {@link declaredFreshnessFacts}
 * says. A plan that cannot be read declares nothing.
 */
export function declaredFreshnessIndex(
   plan: Pick<BuildPlan, "sources" | "graphs"> | null | undefined,
   /**
    * The package's extracts: each stamped by the same rule, its fallback
    * `refuse`, fixed (divergence 5).
    */
   extracts?: readonly Pick<
      PlannedExtract,
      "sourceEntityId" | "freshnessWindow" | "freshnessMaxSeconds"
   >[],
): DeclaredFreshnessIndex {
   const declared = new Map<string, (DeclaredFreshness | null)[]>();
   const maxOf = new Map<string, number>();
   const addressOf = new Map<string, string>();
   for (const [sourceID, source] of Object.entries(plan?.sources ?? {})) {
      addressOf.set(sourceID, source.sourceEntityId);
      const list = declared.get(source.sourceEntityId) ?? [];
      // Every source votes, one with no declaration as no fallback means.
      list.push((source.freshness ?? null) as DeclaredFreshness | null);
      declared.set(source.sourceEntityId, list);
      // The bound, the declaration's own: the narrowest of the table's.
      const max = source.freshnessMaxSeconds;
      if (max !== undefined) {
         const at = maxOf.get(source.sourceEntityId);
         maxOf.set(
            source.sourceEntityId,
            at === undefined ? max : Math.min(at, max),
         );
      }
   }
   for (const x of extracts ?? []) {
      declared.set(x.sourceEntityId, [
         {
            ...(x.freshnessWindow !== undefined
               ? { window: x.freshnessWindow }
               : {}),
            fallback: EXTRACT_FALLBACK,
         },
      ]);
      if (x.freshnessMaxSeconds !== undefined) {
         maxOf.set(x.sourceEntityId, x.freshnessMaxSeconds);
      }
   }
   const upstreams = new Map<string, Set<string>>();
   for (const graph of plan?.graphs ?? []) {
      for (const level of graph.nodes ?? []) {
         for (const node of level) {
            const address = addressOf.get(node.sourceID);
            if (address === undefined) continue;
            const set = upstreams.get(address) ?? new Set<string>();
            for (const dep of node.dependsOn ?? []) {
               const upstream = addressOf.get(dep);
               if (upstream !== undefined && upstream !== address) {
                  set.add(upstream);
               }
            }
            upstreams.set(address, set);
         }
      }
   }
   const facts = new Map<string, DeclaredFreshnessFacts | undefined>();
   return {
      factsAt(sourceEntityId) {
         if (!facts.has(sourceEntityId)) {
            const fromDeclared = declaredFreshnessFacts(
               declared.get(sourceEntityId) ?? [],
            );
            const max = maxOf.get(sourceEntityId);
            facts.set(
               sourceEntityId,
               max === undefined
                  ? fromDeclared
                  : { ...(fromDeclared ?? {}), freshnessMaxSeconds: max },
            );
         }
         return facts.get(sourceEntityId);
      },
      upstreamsOf(sourceEntityId) {
         return [...(upstreams.get(sourceEntityId) ?? [])];
      },
   };
}

/**
 * Whether a standalone run must rebuild a table it would otherwise carry
 * forward unchanged: its declared window has passed at `at`, or it declares a
 * window and its entry has no anchor to age it by (built before tables were
 * stamped). A table with no window is never past it.
 */
export function pastDeclaredWindow(
   prior: Pick<ManifestEntry, "dataAsOf">,
   facts: DeclaredFreshnessFacts | undefined,
   at: Date,
): boolean {
   if (facts?.freshnessWindowSeconds === undefined) return false;
   if (prior.dataAsOf === undefined) return true;
   return (
      freshnessOf(
         {
            dataAsOf: prior.dataAsOf,
            freshnessWindowSeconds: facts.freshnessWindowSeconds,
         },
         at,
      ) !== "fresh"
   );
}

/** An entry with no freshness facts. */
function withoutFreshness(entry: ManifestEntry): ManifestEntry {
   const {
      dataAsOf: _dataAsOf,
      freshnessWindowSeconds: _window,
      freshnessFallback: _fallback,
      freshnessMaxSeconds: _max,
      ...rest
   } = entry;
   return rest;
}

/** The oldest anchor there is: a table whose age is unknown is never new. */
const UNKNOWN_AGE = new Date(0).toISOString();

/**
 * The anchor of each entry, as `anchorOf(address)`: a carried entry keeps its
 * own `dataAsOf`, or, when it carries none (a host's reference that names
 * none, or an entry from before every database entry carried one), the
 * epoch: never newer than its data, so a table that declares a window reads
 * as past it, and one that refuses refuses. A standalone run rebuilds such a
 * table rather than carry it (materialization_service.ts). A built one is anchored at the run's start,
 * or at the oldest anchor of a stored table it was built from, directly or
 * through others, when that is older: its rows are no newer than what it
 * read. A table it read whose age is unknown anchors it at the epoch, so it
 * is past any window: a standalone run rebuilds such an upstream rather than
 * read it for a windowed table (run_instructions.ts), so this is a guard, not
 * a path.
 */
function anchorsOf(
   entries: Readonly<Record<string, ManifestEntry>>,
   index: Pick<DeclaredFreshnessIndex, "upstreamsOf">,
   carried: ReadonlySet<string>,
   runStartedAt: Date,
   readFrom?: ReadonlyMap<string, readonly string[]>,
): (address: string) => string | undefined {
   const anchors = new Map<string, string | undefined>();
   const visiting = new Set<string>();
   const anchorOf = (address: string): string | undefined => {
      if (anchors.has(address)) return anchors.get(address);
      const entry = entries[address];
      if (!entry) return undefined;
      if (carried.has(address)) {
         const anchor = entry.dataAsOf ?? UNKNOWN_AGE;
         anchors.set(address, anchor);
         return anchor;
      }
      if (visiting.has(address)) return runStartedAt.toISOString();
      visiting.add(address);
      let oldest = runStartedAt.getTime();
      for (const upstream of [
         ...index.upstreamsOf(address),
         ...(readFrom?.get(address) ?? []),
      ]) {
         if (!entries[upstream]) continue;
         const at = anchorOf(upstream);
         const ms = at === undefined ? NaN : Date.parse(at);
         // A table of unknown age is as old as can be, never new.
         oldest = Math.min(oldest, Number.isNaN(ms) ? 0 : ms);
      }
      visiting.delete(address);
      const anchor = new Date(oldest).toISOString();
      anchors.set(address, anchor);
      return anchor;
   };
   return anchorOf;
}

/**
 * A standalone run's entries, each stamped from its table's declarations:
 * the declared window and fallback, and `dataAsOf`, the instant its data is
 * as of ({@link anchorsOf}). Every database entry carries its `dataAsOf`,
 * whether or not its table declares a window; one whose table declares
 * nothing carries no window or fallback, so it is never stale.
 */
export function stampDeclaredFreshness(
   entries: Readonly<Record<string, ManifestEntry>>,
   index: DeclaredFreshnessIndex,
   carried: ReadonlySet<string>,
   runStartedAt: Date,
   /** Stored tables a build read that the plan's edges do not name. */
   readFrom?: ReadonlyMap<string, readonly string[]>,
): Record<string, ManifestEntry> {
   const anchorOf = anchorsOf(entries, index, carried, runStartedAt, readFrom);
   const stamped: Record<string, ManifestEntry> = {};
   for (const [address, entry] of Object.entries(entries)) {
      // Every kind is stamped by the one rule: its declared window,
      // fallback and max. An extract's entry keeps the `dataAsOf` its build
      // read its rows at, which its age is measured from; its fallback is
      // `refuse`, fixed, and its max the declaration's (a host may tighten
      // it on the manifest it binds, never loosen it). A failed build's
      // entry (`error`) describes no table: no anchor, no columns, and the
      // binder skips it.
      if (entry.error !== undefined) {
         stamped[address] = entry;
         continue;
      }
      const dataAsOf =
         entry.extract !== undefined ? entry.dataAsOf : anchorOf(address);
      stamped[address] = {
         ...withoutFreshness(entry),
         ...(dataAsOf !== undefined ? { dataAsOf } : {}),
         ...(index.factsAt(address) ?? {}),
      };
   }
   return stamped;
}

/**
 * A host-orchestrated run's entries: each database entry with its
 * `dataAsOf` ({@link anchorsOf}). The host owns the window and fallback of
 * the manifest it distributes, but not to loosen the declaration: a
 * declared `refuse` stays `refuse`, and the declared max is only tightened.
 */
export function stampDataAsOf(
   entries: Readonly<Record<string, ManifestEntry>>,
   index: Pick<DeclaredFreshnessIndex, "upstreamsOf"> &
      Partial<Pick<DeclaredFreshnessIndex, "factsAt">>,
   carried: ReadonlySet<string>,
   runStartedAt: Date,
   readFrom?: ReadonlyMap<string, readonly string[]>,
): Record<string, ManifestEntry> {
   const anchorOf = anchorsOf(entries, index, carried, runStartedAt, readFrom);
   const stamped: Record<string, ManifestEntry> = {};
   for (const [address, entry] of Object.entries(entries)) {
      const dataAsOf =
         entry.extract === undefined && entry.error === undefined
            ? anchorOf(address)
            : undefined;
      const anchored = dataAsOf !== undefined ? { ...entry, dataAsOf } : entry;
      // The host's window and fallback stand, but a declared `refuse` is
      // tighten-only, and the declaration's max a host may only tighten:
      // one rule with the bind's (domain/freshness.ts).
      const declared = index.factsAt?.(address);
      stamped[address] = stampFreshnessFallback(
         stampFreshnessMax(anchored, declared?.freshnessMaxSeconds),
         declared?.freshnessFallback,
      );
   }
   return stamped;
}
