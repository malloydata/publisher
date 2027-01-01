// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The tables that serve a package, from its plan and what is bound: which
 * manifest entries the plan admits ({@link admittedEntries}), and the snapshot of
 * those, each held to its column contract and to its declared freshness
 * ({@link snapshotOfPlan}). Pure: it logs, counts and reads nothing.
 */

import {
   applyObservedColumns,
   bindDatabaseEntries,
   type ConnectionGuard,
   connectionsByAddress,
   deriveDatabaseServeBindings,
   type DriftDeclaration,
   type IncompatibleTable,
   type UnreadTable,
   type WidenedTable,
} from "./serve/bind";
import {
   type Binding,
   makeSnapshot,
   type RefusingTable,
   type Snapshot,
   unaddressedHandle,
} from "./domain/binding";
import {
   type ColumnContract,
   type KeyedSource,
   keyUniquenessOfContract,
   parseContract,
} from "./domain/column_contract";
import {
   refusesPastBound,
   storeFailureFallbackOf,
   withDeclaredFreshness,
} from "./domain/freshness";
import { heldRefused } from "./domain/never_live";
import type {
   DatabaseSourceEligibility,
   PackagePlan,
   RefusingDeclaration,
} from "./domain/package_plan";
import { savedBasesOf } from "./domain/saved_bases";
import { pairLeavesOf, type StoredColumn } from "./domain/table_plans";
import type {
   BuildPlan,
   FreshnessManifest,
   ManifestEntry,
   ObservedColumns,
} from "./domain/types";
import { servedFreshnessIndex } from "./run/freshness_stamp";

/** What a bind and a snapshot read of a plan, and of the settings with it. */
export interface PlanInForce {
   /** What new entries are judged by; empty while a derivation has failed. */
   sources: NonNullable<BuildPlan["sources"]>;
   /** What serving reads, which outlasts a failed derivation. */
   serving: BuildPlan | null;
   /** Undefined: not known, so no entry is admitted. */
   eligibility: DatabaseSourceEligibility | undefined;
   materializePlans: PackagePlan["materializePlans"];
   asOfBuild: NonNullable<PackagePlan["asOfBuild"]>;
   compilerKeys: PackagePlan["compilerKeys"];
   /** See `PackagePlan.sourceBases`. */
   sourceBases: PackagePlan["sourceBases"];
   /** See `PackagePlan.heldRollups`. */
   heldRollups: PackagePlan["heldRollups"];
   /** What must never answer live while the plan, or its file's part of it, is not known. */
   refusing?: readonly RefusingDeclaration[];
   /** The addresses that an edit of a connection took out of serving. */
   unbound: ReadonlySet<string>;
   guard: ConnectionGuard;
   /** See `deriveDatabaseServeBindings`. */
   persistSchema?(sourceID: string): StoredColumn[] | undefined;
   /** The build sources of persisted views, which no source is served from. */
   viewBuilds?(): ReadonlySet<string>;
}

/**
 * `entries`, each given the key checks its contract records
 * (`keyUniquenessOfContract`): the rollup and source checks, and a pair
 * table's leaf checks, named through the plan's pair paths, all under the
 * primary keys the models declare. The contract is the one store of key
 * verdicts, for a table this server built and one a host built alike; a
 * verdict an entry brings any other way is dropped. A primary key the models
 * moved finds no check recorded under it, and its joins to rollups and
 * through pair tables answer live.
 */
export function withKeyChecks<
   E extends { contract?: unknown; keyUniqueness?: unknown },
>(
   entries: Readonly<Record<string, E>>,
   /** Asked once, and only when an entry has a contract. */
   declared: () => Pick<PlanInForce, "sources" | "materializePlans"> & {
      /** Every source the models declare with a primary key. */
      keyed: readonly KeyedSource[];
   },
): Readonly<Record<string, E>> {
   let known: ReturnType<typeof declared> | undefined;
   let leaves: ReturnType<typeof pairLeavesByAddress> | undefined;
   let out: Record<string, E> | undefined;
   for (const [id, entry] of Object.entries(entries)) {
      let keyUniqueness;
      if (entry.contract !== undefined) {
         known ??= declared();
         leaves ??= pairLeavesByAddress(known);
         keyUniqueness = keyUniquenessOfContract(
            entry.contract,
            known.keyed,
            leaves.get(id),
         );
      }
      if (!keyUniqueness && entry.keyUniqueness === undefined) continue;
      out ??= { ...entries };
      if (keyUniqueness) {
         out[id] = { ...entry, keyUniqueness };
      } else {
         const { keyUniqueness: _stale, ...rest } = entry;
         out[id] = rest as E;
      }
   }
   return out ?? entries;
}

/** Each pair table's leaves in the plan ({@link pairLeavesOf}), by the table's content address. */
function pairLeavesByAddress(
   plan: Pick<PlanInForce, "sources" | "materializePlans">,
): Map<string, ReturnType<typeof pairLeavesOf>> {
   const out = new Map<string, ReturnType<typeof pairLeavesOf>>();
   for (const [sourceID, source] of Object.entries(plan.sources)) {
      const table = plan.materializePlans[sourceID];
      const leaves = table ? pairLeavesOf(table) : [];
      if (leaves.length > 0) out.set(source.sourceEntityId, leaves);
   }
   return out;
}

/** The database entries the plan admits, and those it declines with why. */
export function admittedEntries(
   plan: PlanInForce,
   entries: FreshnessManifest,
): ReturnType<typeof bindDatabaseEntries> {
   const dialects = new Map<string, string>();
   const planned = Object.values(plan.sources);
   for (const source of planned) {
      if (source.sourceEntityId && source.dialect) {
         dialects.set(source.sourceEntityId, source.dialect);
      }
   }
   return bindDatabaseEntries({
      entries,
      eligibility: plan.eligibility,
      dialects,
      connections: connectionsByAddress(planned),
      guard: plan.guard,
   });
}

/**
 * The served copy's bindings for the database `#(materialize)` and v1
 * `#@ persist` tables that `entries` hold, admitted by the plan's positive
 * eligibility, keyed by content address.
 */
export function databaseServeBindings(
   plan: PlanInForce,
   entries: FreshnessManifest,
): Binding[] {
   const sources = plan.serving?.sources ?? {};
   const viewBuilds = plan.viewBuilds?.();
   return deriveDatabaseServeBindings({
      entries,
      planSources: sources,
      materializePlans: plan.materializePlans,
      eligible: (sourceID) =>
         !!plan.eligibility?.eligibleEntityIds.has(
            sources[sourceID]?.sourceEntityId ?? "",
         ),
      ...(plan.persistSchema && { persistSchema: plan.persistSchema }),
      notPersist: (sourceID) => viewBuilds?.has(sourceID) === true,
      guard: plan.guard,
   });
}

export interface PlanSnapshot {
   snapshot: Snapshot;
   /** Equal exactly when the bindings are. */
   signature: string;
   outcome: {
      unread: UnreadTable[];
      /** Bound tables whose entry carries no column contract. */
      contractMissing: string[];
      /** Bound tables that no longer match their contract. */
      incompatible: IncompatibleTable[];
      /** Bound tables kept whose columns read now as a lossless widening. */
      widened: WidenedTable[];
   };
}

/** The snapshot of `entries`, each table held to `observed`. */
export function snapshotOfPlan(
   plan: PlanInForce,
   bound: {
      entries: FreshnessManifest;
      observed: ReadonlyMap<string, ObservedColumns> | undefined;
      /** Tables that a stored read failed on, which serve nothing. */
      readFailed: ReadonlySet<string>;
      /** What the manifest names, before the bind left anything out. */
      named: FreshnessManifest;
      extracts: readonly ManifestEntry[];
      mode: Snapshot["mode"];
      /** The widened tables of the last snapshot, whose stamps are kept. */
      widened: readonly WidenedTable[];
      /** Its bindings array is kept when the bindings are unchanged. */
      previous?: { bindings: readonly Binding[]; signature: string };
   },
): PlanSnapshot {
   const { entries, readFailed, previous, mode } = bound;
   // Each database table held to the columns its warehouse holds now.
   const observed = applyObservedColumns({
      entries,
      bindings: databaseServeBindings(plan, entries),
      observed: bound.observed,
      declared: (id) => driftDeclaration(plan, id),
   });
   const outcome = {
      // A table a stored read failed on is unread until the rebind reads
      // it: a failed read is never a verdict on the table (a swap's
      // rename window, a permission, a live table it joined).
      unread: [
         ...observed.unread,
         ...[...readFailed].map((id) => ({
            sourceEntityId: id,
            reason: "not_read" as const,
            detail: "a query's read of it failed; it is read again",
         })),
      ],
      contractMissing: observed.contractMissing,
      incompatible: observed.incompatible,
      // Stamped when a bind first finds a table widened: a later
      // snapshot that finds the same columns keeps the stamp.
      widened: observed.widened.map((w) => {
         const before = bound.widened.find(
            (p) =>
               p.sourceEntityId === w.sourceEntityId &&
               p.narrowed === w.narrowed &&
               p.columns.join("\u0000") === w.columns.join("\u0000"),
         );
         return {
            ...w,
            detectedAt: before?.detectedAt ?? new Date().toISOString(),
         };
      }),
   };
   const { addresses, binding: asOfBuild } = asOfBuildTables(plan);
   // Every table held to its declarations alone: their window, fallback
   // and max, whatever its manifest entry carried (domain/freshness.ts).
   // Sources sharing a table hold it to the strictest of theirs: the
   // narrowest window and max, and `refuse` over `live`
   // (declaredFreshnessIndex). A simulated table has no window or max.
   const declared = servedFreshnessIndex(plan.serving, mode === "simulated");
   const bindings = observed.bindings.map((b) => {
      const stamped = withDeclaredFreshness(
         b,
         declared.factsAt(b.virtualHandle),
      );
      const resolved = storeFailureFallbackOf(
         stamped.kind,
         stamped.freshnessFallback,
      );
      const withFailure =
         resolved !== undefined
            ? { ...stamped, storeFailureFallback: resolved }
            : stamped;
      return asOfBuild(withFailure)
         ? { ...withFailure, asOfBuild: true }
         : withFailure;
   });
   // A table a stored read failed on serves nothing until the rebind
   // judges it again, nor does one a connection edit unbound until a plan
   // derived after the edit holds its address again.
   const failed =
      plan.unbound.size === 0
         ? readFailed
         : new Set([...readFailed, ...plan.unbound]);
   const served =
      failed.size === 0
         ? bindings
         : bindings.filter((b) => !failed.has(b.virtualHandle));
   bindings.splice(0, bindings.length, ...served);
   const signature = JSON.stringify(bindings);
   const servedEntries = Object.fromEntries(
      Object.entries(observed.entries)
         .filter(([id]) => !failed.has(id))
         .map(([id, e]) => [
            id,
            withDeclaredFreshness(e, declared.factsAt(id)),
         ]),
   );
   const made = makeSnapshot(
      previous && previous.signature === signature
         ? previous.bindings
         : Object.freeze(bindings),
      addresses.size === 0
         ? servedEntries
         : Object.fromEntries(
              Object.entries(servedEntries).map(([id, e]) => [
                 id,
                 addresses.has(id) ? { ...e, asOfBuild: true } : e,
              ]),
           ),
      plan.compilerKeys,
      servedContracts(bindings, servedEntries, entries),
      mode,
      bound.extracts,
      refusingTables(
         plan,
         bound.named,
         new Set([
            ...bindings.map((b) => b.virtualHandle),
            ...Object.keys(servedEntries),
         ]),
      ),
   );
   const snapshot = Object.freeze({
      ...made,
      saved: savedBasesOf(
         plan.sourceBases,
         [...made.handles.values()].flatMap((h) =>
            h.kind === "stored" ? (h.refusing?.sourceIDs ?? []) : [],
         ),
      ),
   });
   return { snapshot, signature, outcome };
}

/**
 * Each planned stored table whose fallback refuses live, by address, with
 * the sources it stores (`Snapshot.refusing`). An extract's entry is the
 * extract binder's to refuse, so it is left out.
 */
function refusingTables(
   plan: PlanInForce,
   /** What the manifest names: a table withdrawn for drift was built. */
   named: FreshnessManifest,
   /** The addresses the snapshot serves a binding or entry for. */
   held: ReadonlySet<string>,
): Map<string, RefusingTable> {
   const out = new Map<
      string,
      RefusingTable & { readonly sourceIDs: string[] }
   >();
   for (const [sourceID, source] of Object.entries(
      plan.serving?.sources ?? {},
   )) {
      // The fallback its declaration gives it, which alone decides: a
      // declared `refuse` holds while the table is withdrawn, when no
      // binding is left to carry it.
      if (source.extract || !refusesPastBound(source.freshness?.fallback)) {
         continue;
      }
      const at = out.get(source.sourceEntityId);
      if (at) at.sourceIDs.push(sourceID);
      else {
         out.set(source.sourceEntityId, {
            sourceName: source.name,
            sourceIDs: [sourceID],
            built: Object.hasOwn(named, source.sourceEntityId),
            // Built, and left out of the snapshot by the bind.
            ...(Object.hasOwn(named, source.sourceEntityId) &&
            !held.has(source.sourceEntityId)
               ? { withdrawn: true }
               : {}),
         });
      }
   }
   // A refused source, view or named query declared `refuse` has no table and
   // no address: it is held under a handle of its own, unbuilt, so a query that
   // reaches it is refused, never answered live (docs/addressing-design.md §4.1).
   // One that refines a planned source names that source's table, which may answer
   // it. An extract's refusal is the extract binder's.
   // A refinement comes before what it refines: a query that reaches both is told of
   // the one it reads.
   const planned = plan.serving?.sources ?? {};
   const refusedSources = Object.entries(plan.serving?.refusedSources ?? {})
      .map((one) => ({ one, steps: basesAbove(one[0], plan.sourceBases) }))
      .sort((a, b) => b.steps - a.steps)
      .map(({ one }) => one);
   for (const [sourceID, refused] of refusedSources) {
      const rollup = Object.hasOwn(plan.heldRollups, sourceID)
         ? plan.heldRollups[sourceID]
         : undefined;
      if (
         Object.hasOwn(planned, sourceID) ||
         !heldRefused(refused, rollup !== undefined)
      ) {
         continue;
      }
      const base = plannedBaseOf(sourceID, planned, plan.sourceBases);
      const over = base && planned[base]!.sourceEntityId;
      const built = over !== undefined && Object.hasOwn(named, over);
      out.set(unaddressedHandle(sourceID), {
         sourceName: refused.name,
         sourceIDs: [sourceID],
         built,
         ...(built && !held.has(over) ? { withdrawn: true } : {}),
         unplanned: refused.reason,
         ...(over !== undefined ? { over } : {}),
         ...(rollup?.measure ? { measure: rollup.measure } : {}),
      });
   }
   for (const one of plan.refusing ?? []) {
      const bySource = "sourceID" in one;
      const key = bySource ? one.sourceID : `${one.modelPath}#${one.name}`;
      // Refused itself, or stored and never answered live: it is held as that.
      if (
         out.has(unaddressedHandle(key)) ||
         refusesPastBound(planned[key]?.freshness?.fallback)
      ) {
         continue;
      }
      // For a view or a query that was left out: a table that holds the source's rows.
      const base = Object.hasOwn(planned, key)
         ? key
         : plannedBaseOf(key, planned, plan.sourceBases);
      const over = base && planned[base]!.sourceEntityId;
      const built = over !== undefined && Object.hasOwn(named, over);
      out.set(unaddressedHandle(key), {
         sourceName: one.name,
         sourceIDs: bySource ? [one.sourceID] : [],
         ...(bySource && one.heldFor && { heldFor: one.heldFor }),
         ...(over !== undefined ? { over } : {}),
         ...(!bySource && {
            query: { modelPath: one.modelPath, name: one.name },
         }),
         built,
         ...(built && !held.has(over) ? { withdrawn: true } : {}),
      });
   }
   return out;
}

/** How many steps up the bases of `sourceID` are recorded. */
function basesAbove(
   sourceID: string,
   bases: PlanInForce["sourceBases"],
): number {
   const seen = new Set<string>();
   for (let at: string | undefined = sourceID; at && !seen.has(at); ) {
      seen.add(at);
      at = bases[at]?.[0]?.base;
   }
   return seen.size;
}

/**
 * The nearest source with a planned table that `sourceID` refines, past refused ones and
 * those that store nothing. Its table is to answer for `sourceID`, so a base that is only
 * inferred ends the walk: it can be another source with the same fields.
 */
function plannedBaseOf(
   sourceID: string,
   planned: NonNullable<BuildPlan["sources"]>,
   bases: PlanInForce["sourceBases"],
): string | undefined {
   const seen = new Set<string>();
   for (let at: string | undefined = sourceID; at && !seen.has(at); ) {
      seen.add(at);
      at = bases[at]?.find((s) => s.by === "extend" && !s.inferred)?.base;
      if (at && planned[at] && !planned[at].extract) return at;
   }
   return undefined;
}

/**
 * Each served table's column contract, by content address, from its
 * entry. Every one served has one (a table without is never bound).
 */
function servedContracts(
   bindings: readonly Binding[],
   entries: Readonly<FreshnessManifest>,
   /** The entries the bindings were made from, for a table `entries` leaves out. */
   bound: Readonly<FreshnessManifest>,
): Map<string, ColumnContract> {
   const out = new Map<string, ColumnContract>();
   const keep = (id: string, raw: unknown) => {
      if (out.has(id)) return;
      const contract = parseContract(raw);
      if (contract) out.set(id, contract);
   };
   for (const b of bindings) {
      keep(
         b.virtualHandle,
         (entries[b.virtualHandle] ?? bound[b.virtualHandle])?.contract,
      );
   }
   for (const [id, entry] of Object.entries(entries)) keep(id, entry.contract);
   return out;
}

/**
 * The tables the plan marks `asOfBuild`, by content address, for the
 * database manifest entries; and whether a binding reads one (one of its
 * sources, or its content address, is one). Read admission answers an
 * access decision over such a table live.
 */
function asOfBuildTables(plan: PlanInForce): {
   addresses: ReadonlySet<string>;
   binding: (b: Binding) => boolean;
} {
   const ids = new Set(Object.keys(plan.asOfBuild));
   if (ids.size === 0) return { addresses: new Set(), binding: () => false };
   // The plan the bindings and `asOfBuild` are read from: after a failed
   // refresh the current plan is gone, and the last good one still serves.
   const sources = plan.serving?.sources ?? {};
   const addresses = new Set(
      [...ids].flatMap((id) => {
         const address = sources[id]?.sourceEntityId;
         return address ? [address] : [];
      }),
   );
   return {
      addresses,
      binding: (b) =>
         addresses.has(b.virtualHandle) ||
         (b.sourceIDs ?? []).some((id) => ids.has(id)),
   };
}

/**
 * What a bound database table's source declares now, by its content
 * address: its build source's declared columns and connection, which the
 * bind holds the table's contract to (`declared_moved`).
 */
function driftDeclaration(
   plan: PlanInForce,
   sourceEntityId: string,
): DriftDeclaration | undefined {
   const found = Object.entries(plan.sources).find(
      ([, s]) => s.sourceEntityId === sourceEntityId,
   );
   if (!found) return undefined;
   const [, source] = found;
   return {
      columns: source.columns ?? [],
      connectionName: source.connectionName,
   };
}
