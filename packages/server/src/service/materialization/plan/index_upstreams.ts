// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which planned tables each `#(index)` dimension's value queries may be
 * answered from (`BuildPlan.indexes`), so a host re-embeds only the indexes
 * a run could have changed.
 *
 * The reach is the union of three over-approximations, each covering what
 * the others miss:
 *
 * - The recorded lookups: Malloy's own, while the fingerprint query compiled
 *   (`service/entities/index_reach_record.ts`): exact for the SQL it emits,
 *   through a query stage that names its source and a refinement that lost
 *   its `sourceID`.
 * - The struct walk: every struct marked persistent beneath the indexed source, by build
 *   ID ({@link persistentStructs}, {@link buildIdOf}): joins the fingerprint
 *   SQL left out (an optional given unset, a narrower query), and the
 *   cross-check that each one's ID could be computed at all.
 * - The declared reach: every sourceID the indexed source reaches by its edges
 *   ({@link reachableSourceIDs}): the tables only Publisher reads
 *   (`#(materialize)`, `storage=`, which the served copy re-roots, joins
 *   included), and every rollup over any of them.
 *
 * The first two give build IDs, matched to planned sources as the bind matches
 * them (an address, or the compiler key it is filed under); one that matches
 * none makes the reach unknown. The reach is held by sourceID, so a
 * connection edit's re-derived plan renders each source's new address
 * without walking again ({@link renderIndexes}).
 *
 * Pure.
 */

import type { ModelDef } from "@malloydata/malloy";
import { resolveStructRefSource } from "../../governance/ir/prepared_query";
import type {
   IndexedDimension,
   IndexReach,
   IndexUpstreamsEntry,
   IndexUpstreamsUnknown,
} from "../domain/index_upstreams";
import type { BuildPlan } from "../domain/types";
import {
   buildIdOf,
   findsComposite,
   persistentStructs,
} from "../text/persist_build_ids";
import { reachableSourceIDs } from "../text/source_map";

type WireIndexUpstreams = NonNullable<BuildPlan["indexes"]>[number];

/** What the reach of a load's dimensions is computed against. */
export interface IndexReachInputs {
   /** Each model file's compiled model, by package-relative path. */
   modelDefOf(modelPath: string): ModelDef | undefined;
   /** The load's wire plan; null when it plans nothing. */
   plan: BuildPlan | null;
   /** The compiler key each address is filed under, where the two differ. */
   compilerKeys: Readonly<Record<string, string>>;
   /** Each build connection's digest, as the plan addressed by. */
   connectionDigests: Readonly<Record<string, string>>;
}

type BoundSource = Extract<IndexReach, { bound: unknown }>["bound"][number];

/** The planned sources one build ID matched, or why none did. */
type Matched = { bound: BoundSource[] } | { unknown: IndexUpstreamsUnknown };

/** What the indexed source itself reaches, whatever field is indexed. */
type RootReach =
   | { buildIds: string[]; reachable: string[] }
   | { unknown: IndexUpstreamsUnknown };

/**
 * Each dimension's reach, against the plan of the load that compiled it.
 * Never throws: a reach that could not be read is unknown.
 */
export function indexReaches(
   dimensions: readonly IndexedDimension[],
   inputs: IndexReachInputs,
): IndexUpstreamsEntry[] {
   const roots = new Map<string, RootReach>();
   const match = buildIdMatcher(inputs);
   return dimensions.map((dim) => {
      const { recorded, ...dimension } = dim;
      let reach: IndexReach;
      try {
         const root = rootSourceOf(dim.sourceName);
         const key = `${dim.modelPath}\0${root}`;
         let rootReach = roots.get(key);
         if (!rootReach) {
            rootReach = rootReachOf(
               inputs.modelDefOf(dim.modelPath),
               root,
               inputs,
            );
            roots.set(key, rootReach);
         }
         reach = reachOf(recorded, rootReach, match);
      } catch {
         reach = { unknown: "threw" };
      }
      return { dimension, reach };
   });
}

/** The runnable source a (possibly dotted, join-only) source name is under. */
function rootSourceOf(sourceName: string): string {
   const dot = sourceName.indexOf(".");
   return dot === -1 ? sourceName : sourceName.slice(0, dot);
}

/** The struct walk and the declared reach of `rootName` in `modelDef`. */
function rootReachOf(
   modelDef: ModelDef | undefined,
   rootName: string,
   inputs: IndexReachInputs,
): RootReach {
   const root = modelDef
      ? resolveStructRefSource<object>(rootName, modelDef)
      : undefined;
   if (!modelDef || !root) return { unknown: "unresolved_root" };
   const composite = findsComposite(root);
   if (composite === undefined) return { unknown: "depth_limit" };
   if (composite) return { unknown: "composite" };
   const { structs, tooDeep } = persistentStructs(root);
   if (tooDeep) return { unknown: "depth_limit" };
   const buildIds: string[] = [];
   for (const struct of structs) {
      const connection = (struct as { connection?: unknown }).connection;
      const digest =
         typeof connection === "string"
            ? inputs.connectionDigests[connection]
            : undefined;
      if (digest === undefined) return { unknown: "digest_missing" };
      const id = buildIdOf(modelDef, struct, digest);
      if (id === undefined) return { unknown: "build_id" };
      buildIds.push(id);
   }
   return {
      buildIds,
      reachable: [...reachableSourceIDs([root], modelDef)].sort(),
   };
}

/** The recorded lookups joined with the root's reach, build IDs matched to sources. */
function reachOf(
   recorded: IndexedDimension["recorded"],
   root: RootReach,
   match: (buildId: string) => Matched,
): IndexReach {
   if (!recorded) return { unknown: "threw" };
   if ("unknown" in recorded) return recorded;
   if ("unknown" in root) return root;
   const bound = new Map<string, string>();
   for (const id of new Set([...recorded.buildIds, ...root.buildIds])) {
      const matched = match(id);
      if ("unknown" in matched) return matched;
      for (const { sourceID, connectionName } of matched.bound) {
         bound.set(sourceID, connectionName);
      }
   }
   return {
      bound: [...bound]
         .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
         .map(([sourceID, connectionName]) => ({ sourceID, connectionName })),
      reachable: root.reachable,
   };
}

/**
 * The planned sources a build ID matches: every one whose address is it, or
 * whose address is filed under it (`compilerKeys`), as the bind and Malloy's
 * substitution read the manifest. None matched: unknown (`unmatched`).
 */
function buildIdMatcher(
   inputs: IndexReachInputs,
): (buildId: string) => Matched {
   const byKey = new Map<string, BoundSource[]>();
   const add = (key: string, entry: BoundSource) => {
      const list = byKey.get(key);
      if (list) list.push(entry);
      else byKey.set(key, [entry]);
   };
   for (const [sourceID, source] of Object.entries(
      inputs.plan?.sources ?? {},
   )) {
      const entry = { sourceID, connectionName: source.connectionName };
      add(source.sourceEntityId, entry);
      const key = inputs.compilerKeys[source.sourceEntityId];
      if (key !== undefined && key !== source.sourceEntityId) add(key, entry);
   }
   return (buildId) => {
      const bound = byKey.get(buildId);
      return bound ? { bound } : { unknown: "unmatched" };
   };
}

/** What {@link renderIndexes} reads of the plan in force besides the wire plan. */
export interface IndexRenderInputs {
   /**
    * The connections the plan resolved (its digests' keys): a source on any
    * other was skipped, so no run builds it.
    */
   resolvedConnections: ReadonlySet<string>;
   /** Each planned rollup's base, by sourceID; null when the compiler named none. */
   rollupBases: Readonly<Record<string, string | null>>;
}

/**
 * The wire `indexes` of `plan`, each reach rendered as the current address
 * of every source it names, and the cause of each entry that is `null`.
 *
 * A bound source is listed while it is planned, dropped when the plan now
 * refuses or skipped it (no table, so no run changes it), and otherwise
 * makes the entry unknown: omitted, unaddressable, or gone. A reachable
 * source is listed while it is planned, with every rollup over it, and makes
 * the entry unknown when the plan could not say whether it is planned.
 */
export function renderIndexes(
   entries: readonly IndexUpstreamsEntry[],
   plan: BuildPlan,
   inputs: IndexRenderInputs,
): { indexes: WireIndexUpstreams[]; unknown: IndexUpstreamsUnknown[] } {
   const unknown: IndexUpstreamsUnknown[] = [];
   const omitted = new Set(
      (plan.omittedSources ?? []).map((omission) => omission.sourceID),
   );
   const omittedFiles = new Set(
      (plan.omittedFiles ?? []).map((omission) => omission.file),
   );
   const lost = (sourceID: string): boolean => {
      if (omitted.has(sourceID)) return true;
      const at = sourceID.indexOf("@");
      return at !== -1 && omittedFiles.has(sourceID.slice(at + 1));
   };
   const indexes = entries.map(({ dimension, reach }) => {
      const rendered = renderReach(reach, plan, inputs, lost);
      if (!Array.isArray(rendered)) unknown.push(rendered.unknown);
      return {
         modelPath: dimension.modelPath,
         sourceName: dimension.sourceName,
         fieldName: dimension.fieldName,
         sqlHash: dimension.sqlHash,
         requiredFilterDimensions: dimension.requiredFilterDimensions,
         readsSourceEntityIds: Array.isArray(rendered) ? rendered : null,
      };
   });
   indexes.sort(
      (a, b) =>
         compare(a.modelPath, b.modelPath) ||
         compare(a.sourceName, b.sourceName) ||
         compare(a.fieldName, b.fieldName),
   );
   return { indexes, unknown };
}

function compare(a: string, b: string): number {
   return a < b ? -1 : a > b ? 1 : 0;
}

function renderReach(
   reach: IndexReach,
   plan: BuildPlan,
   inputs: IndexRenderInputs,
   lost: (sourceID: string) => boolean,
): string[] | { unknown: IndexUpstreamsUnknown } {
   if ("unknown" in reach) return reach;
   const sources = plan.sources ?? {};
   const ids = new Set<string>();
   // Refused or skipped: no table, so no run changes the index through it.
   const tableless = new Set<string>();
   for (const { sourceID, connectionName } of reach.bound) {
      const planned = sources[sourceID];
      if (planned) ids.add(planned.sourceEntityId);
      else if (
         plan.refusedSources?.[sourceID] ||
         !inputs.resolvedConnections.has(connectionName)
      ) {
         tableless.add(sourceID);
      } else return { unknown: "not_planned" };
   }
   const reachable = new Set(reach.reachable);
   for (const sourceID of reachable) {
      const planned = sources[sourceID];
      if (planned) ids.add(planned.sourceEntityId);
      else if (lost(sourceID) && !tableless.has(sourceID)) {
         return { unknown: "not_planned" };
      }
   }
   for (const [rollup, base] of Object.entries(inputs.rollupBases)) {
      const planned = sources[rollup];
      if (planned && (base === null || reachable.has(base))) {
         ids.add(planned.sourceEntityId);
      }
   }
   return [...ids].sort();
}
