// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which planned tables each `#(index)` dimension's value queries may be
 * answered from (`BuildPlan.indexes`), so a host re-embeds only the indexes
 * a run could have changed.
 *
 * The reach is the union of four over-approximations, each covering what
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
 *   (`#(materialize)`, which the served copy re-roots, joins included), and every rollup over any of them.
 * - The tables read: an extract's reader compiles to a plain table on the
 *   managed connection, named by the extract's address, which is stable
 *   across its generations; the struct walk collects every table's name, and
 *   the plan lists each planned extract whose address is among them.
 *
 * The first two give build IDs, matched to planned sources as the bind matches
 * them (an address, or the compiler key it is filed under); one that matches
 * none makes the reach unknown. The reach is held by sourceID, so a
 * connection edit's re-derived plan renders each source's new address
 * without walking again ({@link renderIndexes}).
 *
 * Where it is computed: the load worker computes each indexed source's reach
 * ({@link RootReaches}) and sends it with the load; the main thread matches
 * it against the plan in force ({@link indexReaches}) and renders it
 * ({@link renderIndexes}). A load whose reach the worker did not compute
 * walks here, one source per task ({@link indexReachesYielding}). A plan
 * that stores nothing walks nothing ({@link planStoresNothing}).
 *
 * Pure, but for {@link indexReachesYielding}'s yields.
 */

import { overlayKey } from "../../core/overlay_key";
import { parseSourceID } from "../../core/source_identity";
import type { ModelDef } from "@malloydata/malloy";
import path from "path";
import { resolveStructRefSource } from "../../model/ir/prepared_query";
import type {
   IndexedDimension,
   IndexReach,
   IndexUpstreamsEntry,
   IndexUpstreamsUnknown,
   RootReach,
   WorkerIndexReach,
} from "../domain/index_upstreams";
import type { BuildPlan } from "../domain/types";
import { buildIdOf, scanStruct } from "../text/persist_build_ids";
import { reachableSourceIDs } from "../text/source_map";
import { yieldToEventLoop } from "../../core/event_loop_yield";
import { diskFile } from "../../core/compile_root";
import { mayNameSavedTarget, savedTargetPath } from "../../core/saved_target";

type WireIndexUpstreams = NonNullable<BuildPlan["indexes"]>[number];

/** What an indexed source's reach is computed against ({@link RootReaches}). */
export interface RootReachInputs {
   /** Each model file's compiled model, by package-relative path. */
   modelDefOf(modelPath: string): ModelDef | undefined;
   /** Each build connection's digest, as the plan addressed by. */
   connectionDigests: Readonly<Record<string, string>>;
   /**
    * A sourceID's declaration, read in the file that declares it (the file
    * its URL names); undefined when no model of the package declares it.
    */
   declaredSource(
      sourceID: string,
   ): { struct: object; modelDef: ModelDef } | undefined;
   /**
    * The plan holds no stored source of any kind, extracts included
    * ({@link planStoresNothing}): no table any run builds, so every reach is
    * empty and nothing is walked.
    */
   storesNothing: boolean;
}

/** What the reach of a load's dimensions is computed against. */
interface IndexReachInputs extends RootReachInputs {
   /** The load's wire plan; null when it plans nothing. */
   plan: BuildPlan | null;
   /** The compiler key each address is filed under, where the two differ. */
   compilerKeys: Readonly<Record<string, string>>;
}

type BoundSource = Extract<IndexReach, { bound: unknown }>["bound"][number];

/** The planned sources one build ID matched, or why none did. */
type Matched = { bound: BoundSource[] } | { unknown: IndexUpstreamsUnknown };

/**
 * Whether a derived plan holds no stored source of any kind: nothing
 * planned, refused, skipped (`buildConnectionNames` names every connection a
 * persist source builds on, skipped and refused ones included), omitted or
 * lost to a failed file, no rollup and no extract (`holdsExtract`: one the
 * package declares, planned or refused). Then no run builds any table, so no
 * index's reach can name one, and the struct walks are skipped. False for a
 * plan that was not derived (`derived` false): what it holds is not known.
 *
 * Every kind of stored table the plan can hold must count here, or an index
 * reading one lists `[]` and is never re-embedded.
 */
export function planStoresNothing(
   derived: boolean,
   plan: BuildPlan | null,
   buildConnectionNames: Iterable<string>,
   rollupBases: Readonly<Record<string, unknown>>,
   holdsExtract: boolean,
): boolean {
   if (!derived || holdsExtract) return false;
   const empty = (o: object | undefined) =>
      o === undefined || Object.keys(o).length === 0;
   return (
      (plan === null ||
         (empty(plan.sources) &&
            empty(plan.refusedSources) &&
            (plan.omittedSources ?? []).length === 0 &&
            (plan.omittedFiles ?? []).length === 0)) &&
      [...buildConnectionNames].length === 0 &&
      empty(rollupBases)
   );
}

/**
 * A sourceID's declaration in the model file its URL names, by its name
 * there, among the package's models at `packagePath`; undefined when no
 * model of the package declares it ({@link RootReachInputs.declaredSource}).
 */
export function declaredSourceIn(
   packagePath: string,
   sourceID: string,
   modelDefOf: (modelPath: string) => ModelDef | undefined,
): { struct: object; modelDef: ModelDef } | undefined {
   const at = parseSourceID(sourceID);
   if (!at) return undefined;
   let modelPath: string;
   try {
      modelPath = path
         .relative(
            path.resolve(packagePath),
            path.resolve(diskFile(packagePath, at.url)),
         )
         .split(path.sep)
         .join("/");
   } catch {
      return undefined;
   }
   const modelDef = modelDefOf(modelPath);
   const struct = modelDef?.contents[at.name];
   return modelDef && struct && typeof struct === "object"
      ? { struct, modelDef }
      : undefined;
}

/** The key one indexed source's reach is held under: its model and its root source. */
export function rootReachKey(modelPath: string, sourceName: string): string {
   return `${modelPath}\0${rootSourceOf(sourceName)}`;
}

/** The runnable source a (possibly dotted, join-only) source name is under. */
function rootSourceOf(sourceName: string): string {
   const dot = sourceName.indexOf(".");
   return dot === -1 ? sourceName : sourceName.slice(0, dot);
}

/**
 * The reach of each indexed source, computed once per source however many
 * of its dimensions are indexed, with each source reached on the way read
 * once for all of them. Never throws: a reach that could not be read is
 * unknown.
 */
export class RootReaches {
   private readonly roots = new Map<string, RootReach>();
   private readonly declared = new Map<string, RootReach>();

   constructor(private readonly inputs: RootReachInputs) {}

   has(key: string): boolean {
      return this.roots.has(key);
   }

   of(modelPath: string, sourceName: string): RootReach {
      const key = rootReachKey(modelPath, sourceName);
      let reach = this.roots.get(key);
      if (!reach) {
         try {
            reach = this.compute(modelPath, rootSourceOf(sourceName));
         } catch {
            reach = { unknown: "threw" };
         }
         this.roots.set(key, reach);
      }
      return reach;
   }

   entries(): [string, RootReach][] {
      return [...this.roots];
   }

   /** The struct walk and the declared reach of `rootName` in its model. */
   private compute(modelPath: string, rootName: string): RootReach {
      const modelDef = this.inputs.modelDefOf(modelPath);
      const root = modelDef
         ? resolveStructRefSource<object>(rootName, modelDef)
         : undefined;
      if (!modelDef || !root) return { unknown: "unresolved_root" };
      // Nothing is stored, so nothing is reached: no walk.
      if (this.inputs.storesNothing) return { buildIds: [], reachable: [] };
      const first = structReachOf(root, modelDef, this.inputs);
      if ("unknown" in first) return first;
      const buildIds = new Set(first.buildIds);
      const reachable = new Set(first.reachable);
      const tables = new Set(first.tables);
      // Each reached source again, in the file that declares it: a file that
      // only imports an extension's base (an import of an import) holds no
      // definition of it, so its own edges are read only there. To a fixpoint.
      const queue = [...reachable];
      const expanded = new Set<string>();
      while (queue.length > 0) {
         const sourceID = queue.pop()!;
         if (expanded.has(sourceID)) continue;
         expanded.add(sourceID);
         let reach = this.declared.get(sourceID);
         if (!reach) {
            const source = this.inputs.declaredSource(sourceID);
            reach = source
               ? structReachOf(source.struct, source.modelDef, this.inputs)
               : { unknown: "unresolved_source" };
            this.declared.set(sourceID, reach);
         }
         if ("unknown" in reach) return reach;
         for (const id of reach.buildIds) buildIds.add(id);
         for (const table of reach.tables ?? []) tables.add(table);
         for (const next of reach.reachable) {
            if (!reachable.has(next)) {
               reachable.add(next);
               queue.push(next);
            }
         }
      }
      return {
         buildIds: [...buildIds],
         reachable: [...reachable].sort(),
         tables: [...tables].sort(),
      };
   }
}

function indexedRoots(
   dimensions: readonly { modelPath: string; sourceName: string }[],
): { modelPath: string; sourceName: string }[] {
   const seen = new Set<string>();
   const roots: { modelPath: string; sourceName: string }[] = [];
   for (const { modelPath, sourceName } of dimensions) {
      const key = rootReachKey(modelPath, sourceName);
      if (seen.has(key)) continue;
      seen.add(key);
      roots.push({ modelPath, sourceName });
   }
   return roots;
}

/**
 * Each dimension's reach, against the plan of the load that compiled it.
 * `computed` holds root reaches already computed (the load worker's), by
 * {@link rootReachKey}; a root it lacks is computed here. Never throws: a
 * reach that could not be read is unknown.
 */
export function indexReaches(
   dimensions: readonly IndexedDimension[],
   inputs: IndexReachInputs,
   computed?: ReadonlyMap<string, RootReach>,
): IndexUpstreamsEntry[] {
   const roots = new RootReaches(inputs);
   const match = buildIdMatcher(inputs);
   return dimensions.map((dim) => {
      const { recorded, ...dimension } = dim;
      let reach: IndexReach;
      try {
         const rootReach =
            computed?.get(rootReachKey(dim.modelPath, dim.sourceName)) ??
            roots.of(dim.modelPath, dim.sourceName);
         reach = reachOf(recorded, rootReach, match);
      } catch {
         reach = { unknown: "threw" };
      }
      return { dimension, reach };
   });
}

/**
 * {@link indexReaches} on the main thread, for the roots `computed` lacks (a
 * load whose entities the main thread planned, or whose worker plan it
 * replaced): each such root is walked in a task of its own, so a package of
 * many indexed sources never holds the event loop for more than one.
 */
export async function indexReachesYielding(
   dimensions: readonly IndexedDimension[],
   inputs: IndexReachInputs,
   computed: ReadonlyMap<string, RootReach> = new Map(),
): Promise<IndexUpstreamsEntry[]> {
   const roots = new RootReaches(inputs);
   const all = new Map(computed);
   for (const { modelPath, sourceName } of indexedRoots(dimensions)) {
      const key = rootReachKey(modelPath, sourceName);
      if (all.has(key)) continue;
      // Nothing to walk when nothing is stored: no task needed.
      if (!inputs.storesNothing) await yieldToEventLoop();
      all.set(key, roots.of(modelPath, sourceName));
   }
   return indexReaches(dimensions, inputs, all);
}

/**
 * The worker's root reaches, when they were computed against the digests
 * and the stored-nothing verdict in force here, so using them changes no
 * entry; otherwise none, and every root is walked on this thread. The
 * models are the worker's own (the main thread hydrates them from the same
 * load), so those are the only inputs that can differ: a plan the main
 * thread derived itself (the worker left it, or it failed there).
 */
export function workerRootReaches(
   computed: WorkerIndexReach | undefined,
   inForce: Pick<RootReachInputs, "connectionDigests" | "storesNothing">,
): ReadonlyMap<string, RootReach> | undefined {
   if (!computed || computed.storesNothing !== inForce.storesNothing) {
      return undefined;
   }
   const a = computed.connectionDigests;
   const b = inForce.connectionDigests;
   const keys = Object.keys(a);
   if (
      keys.length !== Object.keys(b).length ||
      keys.some((k) => !Object.hasOwn(b, k) || a[k] !== b[k])
   ) {
      return undefined;
   }
   return new Map(computed.roots);
}

/**
 * The reach of every indexed source among `dimensions`, as the load worker
 * computes it for {@link WorkerIndexReach}: synchronously, since the worker
 * has no event loop to keep.
 */
export function computeRootReaches(
   dimensions: readonly { modelPath: string; sourceName: string }[],
   inputs: RootReachInputs,
): [string, RootReach][] {
   const roots = new RootReaches(inputs);
   for (const { modelPath, sourceName } of indexedRoots(dimensions)) {
      roots.of(modelPath, sourceName);
   }
   return roots.entries();
}

/** What one struct reaches in `modelDef`: its persistent structs' build IDs, the sourceIDs and the tables it reads. */
function structReachOf(
   struct: object,
   modelDef: ModelDef,
   inputs: Pick<RootReachInputs, "connectionDigests">,
): RootReach {
   const { structs, tooDeep, composite, tablePaths } = scanStruct(struct);
   if (composite) return { unknown: "composite" };
   if (tooDeep) return { unknown: "depth_limit" };
   const buildIds: string[] = [];
   for (const persistent of structs) {
      const connection = (persistent as { connection?: unknown }).connection;
      const digest =
         typeof connection === "string"
            ? inputs.connectionDigests[connection]
            : undefined;
      if (digest === undefined) return { unknown: "digest_missing" };
      const id = buildIdOf(modelDef, persistent, digest);
      if (id === undefined) return { unknown: "build_id" };
      buildIds.push(id);
   }
   return {
      buildIds,
      reachable: [...reachableSourceIDs([struct], modelDef)],
      tables: [...new Set(tablePaths.map(lastTableName))],
   };
}

/** The table of an extract's `<connection>.<name>`. */
const tableOf = (target: string): string =>
   target.slice(target.indexOf(".") + 1);

/**
 * A table path's last name, unquoted and lower case: what an extract's
 * address is compared with (its readers compile to
 * `<destination>.<schema>.<address>`). A save's readers name the declared
 * target, whose whole path is kept: a table elsewhere may have its name.
 */
function lastTableName(tablePath: string): string {
   if (mayNameSavedTarget(tablePath)) return tablePath;
   const last = tablePath.slice(tablePath.lastIndexOf(".") + 1);
   return last.replace(/^["`[]|["`\]]$/g, "").toLowerCase();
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
      ...(root.tables && root.tables.length > 0 ? { tables: root.tables } : {}),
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
interface IndexRenderInputs {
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
 * the entry unknown when the plan could not say whether it is planned. An
 * extract is listed while it is planned and a table the reach reads is at
 * its address; a refused one has no table, so it is dropped. `plan` is the
 * plan as served, its extracts joined.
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
      (plan.omittedFiles ?? []).map((omission) => overlayKey(omission.file)),
   );
   const lost = (sourceID: string): boolean => {
      if (omitted.has(sourceID)) return true;
      const url = parseSourceID(sourceID)?.url;
      return url !== undefined && omittedFiles.has(overlayKey(url));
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

/** Why each of `entries` that `plan` cannot say the upstreams of is unknown. */
export function unknownUpstreams(
   entries: readonly IndexUpstreamsEntry[],
   {
      plan,
      buildConnectionNames,
   }: { plan: BuildPlan | null; buildConnectionNames: readonly string[] },
): IndexUpstreamsUnknown[] {
   if (!plan || entries.length === 0) return [];
   return renderIndexes(entries, plan, {
      resolvedConnections: new Set(buildConnectionNames),
      // A rollup adds an upstream, and makes none unknown.
      rollupBases: {},
   }).unknown;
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
   // An extract's readers read its address, whatever generation is bound.
   const tables = new Set(reach.tables);
   if (tables.size > 0) {
      for (const planned of Object.values(sources)) {
         if (
            planned.extract &&
            (tables.has(planned.sourceEntityId) ||
               tables.has(savedTargetPath(tableOf(planned.extract.target))))
         ) {
            ids.add(planned.sourceEntityId);
         }
      }
   }
   return [...ids].sort();
}

/** One `#(index)` dimension, as an entry of `BuildPlan.indexes` names it. */
export interface IndexedField {
   modelPath: string;
   sourceName: string;
   fieldName: string;
}

/**
 * The entries of `indexes` that describe `field`: its own, or, when the plan
 * lists none for it, every entry of its source in its model. Undefined when
 * the plan is not known, lists nothing for its source, or lists one of them
 * as `null`: its reach is not known.
 */
function entriesOf(
   indexes: readonly WireIndexUpstreams[] | undefined,
   field: IndexedField,
): readonly WireIndexUpstreams[] | undefined {
   if (!indexes) return undefined;
   const ofSource = indexes.filter(
      (e) =>
         e.modelPath === field.modelPath && e.sourceName === field.sourceName,
   );
   const own = ofSource.filter((e) => e.fieldName === field.fieldName);
   const entries = own.length > 0 ? own : ofSource;
   if (entries.length === 0) return undefined;
   return entries.some((e) => e.readsSourceEntityIds === null)
      ? undefined
      : entries;
}

/**
 * Which bound data an `#(index)` dimension's values are read from, as text
 * that changes exactly when a bind serves new data the dimension reads: the
 * identity of each bound table its entries in `indexes` list (`identities`,
 * by content address). A dimension whose reach is not known
 * ({@link entriesOf}) reads every bound table. Empty when it reads none.
 */
export function indexedDataIdentity(
   indexes: readonly WireIndexUpstreams[] | undefined,
   identities: ReadonlyMap<string, string>,
   field: IndexedField,
): string {
   const entries = entriesOf(indexes, field);
   const ids = entries
      ? new Set(entries.flatMap((e) => e.readsSourceEntityIds ?? []))
      : new Set(identities.keys());
   const read = [...ids]
      .filter((id) => identities.has(id))
      .sort()
      .map((id) => [id, identities.get(id)!]);
   return read.length === 0 ? "" : JSON.stringify(read);
}

/**
 * Whether a bind that changed the data of `changed` (content addresses)
 * changed what any of `fields` reads, by the rule {@link indexedDataIdentity}
 * keys its values on: one whose entries list one of them, or one whose reach
 * is not known (no entry, a `null` one, or no plan), which reads every bound
 * table.
 */
export function fieldsReadAny(
   indexes: readonly WireIndexUpstreams[] | undefined,
   fields: readonly IndexedField[],
   changed: ReadonlySet<string>,
): boolean {
   if (changed.size === 0) return false;
   return fields.some((field) => {
      const entries = entriesOf(indexes, field);
      return (
         !entries ||
         entries.some((e) =>
            (e.readsSourceEntityIds ?? []).some((id) => changed.has(id)),
         )
      );
   });
}
