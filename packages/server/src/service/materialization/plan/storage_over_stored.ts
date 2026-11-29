// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The plan-time build of a `storage=` persisted view, named query or
 * `#@ persist` source over upstreams stored in its own destination: the text it compiles there, with
 * each upstream re-rooted on a stand-in of its table as the served copy
 * re-roots it (`chainBuildText`, handed in as a port), compiled against a
 * stand-in for the destination that has DuckDB's dialect and no table. The
 * caller proves the compile builds the planned table (build_plan.ts) and
 * records it, so a run builds from this text or not at all, and never by
 * recomputing its upstreams from raw.
 *
 * Each upstream's stand-in columns are its output fields, each typed as a
 * `storage=` build writes that type. A view or query reaching anything but
 * its upstreams' tables there (the warehouse, another destination) has no
 * text, and is refused.
 */

import { FixedConnectionMap, type PersistSource } from "@malloydata/malloy";
import * as path from "path";
import { pathToFileURL } from "url";
import type {
   BoundStorageColumns,
   ChainBuildRequest,
   PlanChainBuildText,
} from "../domain/chain_build";
import {
   pairLeafContractKeys,
   type MaterializePlan,
   type PersistedQueryPlan,
   type PersistedViewPlan,
   type StoredInDestination,
} from "../domain/table_plans";
import { compileInMemory } from "../text/generated_files";
import {
   generatePersistedResultFile,
   persistedViewCompanionHref,
} from "../text/read_text";
import { SourceMap } from "../text/source_map";
import { plannedSources } from "./addressing";
import { reachedUpstreams } from "./downstream_upstreams";
import { destinationStandIn } from "./materialize_compile";

/** A view or query compiled over its upstreams' stand-ins, or why not. */
export type StorageOverStored =
   | { source: PersistSource; stored: StoredInDestination }
   | { refused: string };

/**
 * Each `storage=` view or query in `plans` and `queries` that reads an
 * upstream stored in its own destination, by build sourceID: its compile
 * over those upstreams' stand-ins, or why it has none. One that reads no
 * such upstream is not listed.
 */
export async function compileStorageOverStored(args: {
   modelDef: unknown;
   modelPath: string;
   modelFile: string;
   plans: readonly PersistedViewPlan[];
   queries: readonly PersistedQueryPlan[];
   chainBuildText?: PlanChainBuildText;
   boundStorageColumns?: BoundStorageColumns;
   materializePlans?: Readonly<Record<string, MaterializePlan>>;
}): Promise<Map<string, StorageOverStored>> {
   const out = new Map<string, StorageOverStored>();
   const map = SourceMap.of(args.modelDef);
   const contents =
      (args.modelDef as { contents?: Record<string, unknown> }).contents ?? {};
   const candidates = [
      ...args.plans.map((plan) => ({
         plan,
         root: map.node(plan.sourceID)?.def,
         authorName: plan.sourceName,
         views: [plan],
         queries: [] as PersistedQueryPlan[],
      })),
      ...args.queries.map((plan) => ({
         plan,
         root: contents[plan.queryName],
         // The query's named run target, its path kept, and the query too.
         authorName: plan.sourceName,
         keepAlso: [plan.queryName],
         views: [] as PersistedViewPlan[],
         queries: [plan],
      })),
   ];
   for (const c of candidates) {
      const destination = c.plan.storage;
      if (destination === undefined || c.root === undefined) continue;
      // An extension of a stored source reads its base's table: the base,
      // a `#@ persist` source the persist leg owns (a query or a `.sql()`
      // source), is the upstream re-rooted.
      // A `#(materialize)` upstream planned as a table is one too, unless
      // it is the parent an extension table reached here builds over: the
      // extension's table is read, not its parent's.
      const materialized = args.materializePlans ?? {};
      const reached = reachedUpstreams(c.root, args.modelDef, map).filter(
         (u) =>
            u.storage === destination &&
            (!u.materialize || materialized[u.sourceID] !== undefined),
      );
      const parents = new Set(
         reached.flatMap((u) => {
            const parent = materialized[u.sourceID]?.buildsOver?.sourceID;
            return parent ? [parent] : [];
         }),
      );
      const upstreams = reached.filter((u) => !parents.has(u.sourceID));
      if (upstreams.length === 0) continue;
      // A pair table holds a row per pair of its inlined join_many, not one
      // per row of its source: its text re-roots it with its join put back
      // (text/pair_reroot.ts), one row per parent, as a database view over
      // it is built. An extension table of a pair parent, built over the
      // parent's table, is not yet built over in its destination.
      const overPair = upstreams.find((u) =>
         overPairParent(u.sourceID, materialized),
      );
      out.set(
         c.plan.buildSourceID,
         overPair
            ? {
                 refused:
                    // Its table is built over its parent's pair table.
                    `its upstream '${overPair.name}' is a pair table, one row ` +
                    `per pair of an inlined join_many, which a view or ` +
                    `query is not yet built over in its destination`,
              }
            : await compileOne({ ...args, map, destination, upstreams, ...c }),
      );
   }
   return out;
}

/**
 * Whether `sourceID`'s `#(materialize)` table is built over a pair table
 * through its `buildsOver` chain (an extension of a pair parent, whose own
 * plan declares no pair). A pair table itself is not.
 */
function overPairParent(
   sourceID: string,
   materialized: Readonly<Record<string, MaterializePlan>>,
): boolean {
   const seen = new Set<string>([sourceID]);
   for (
      let id: string | undefined = materialized[sourceID]?.buildsOver?.sourceID;
      id !== undefined && !seen.has(id);
      id = materialized[id]?.buildsOver?.sourceID
   ) {
      seen.add(id);
      const plan = materialized[id];
      if (plan?.pair || plan?.pairBlocks) return true;
   }
   return false;
}

async function compileOne(args: {
   modelDef: unknown;
   modelPath: string;
   modelFile: string;
   map: SourceMap;
   destination: string;
   upstreams: readonly { sourceID: string; name: string }[];
   plan: PersistedViewPlan | PersistedQueryPlan;
   authorName: string | undefined;
   keepAlso?: readonly string[];
   views: PersistedViewPlan[];
   queries: PersistedQueryPlan[];
   chainBuildText?: PlanChainBuildText;
   boundStorageColumns?: BoundStorageColumns;
   materializePlans?: Readonly<Record<string, MaterializePlan>>;
}): Promise<StorageOverStored> {
   if (args.authorName === undefined) {
      return {
         refused: "its run target is written inline, not a source by name",
      };
   }
   const companionURL = persistedViewCompanionHref(
      pathToFileURL(args.modelFile).href,
   );
   const companion = generatePersistedResultFile(
      args.views,
      args.queries,
      path.basename(args.modelPath),
   );
   if (companion === undefined) {
      return { refused: "its build file could not be written" };
   }
   // A view's source, or a query's run target (absent: none to judge the
   // zone by, so every zone-dependent upstream declines).
   const runTarget = args.plan.sourceID;
   return compileOverStandIns(
      args,
      {
         sourceID: runTarget ?? args.plan.buildSourceID,
         name: args.plan.buildSourceName,
      },
      {
         authorName: args.authorName,
         ...(args.keepAlso ? { keepAlso: args.keepAlso } : {}),
         companion: { url: companionURL, text: companion },
      },
   );
}

/**
 * A `storage=` `#@ persist` source's build over the `#(materialize)` tables
 * in its own destination that its query reads (`upstreams`): the text it
 * compiles there, each upstream re-rooted on a stand-in of its table, or why
 * it has none. The source itself is the build source: its own `#@ persist`
 * line is kept in the text, so the stand-in compile plans it by name.
 */
export async function compilePersistOverStored(args: {
   modelDef: unknown;
   modelPath: string;
   source: PersistSource;
   destination: string;
   upstreams: readonly { sourceID: string; name: string }[];
   chainBuildText?: PlanChainBuildText;
   boundStorageColumns?: BoundStorageColumns;
   materializePlans?: Readonly<Record<string, MaterializePlan>>;
}): Promise<StorageOverStored> {
   return compileOverStandIns(
      { ...args, map: SourceMap.of(args.modelDef) },
      { sourceID: args.source.sourceID, name: args.source.name },
   );
}

/**
 * {@link compileOne}'s compile, for any downstream: the upstreams' stand-ins,
 * the text `chainBuildText` writes over them, and its compile against a
 * stand-in destination, with the downstream's planned source in it.
 */
async function compileOverStandIns(
   args: {
      modelDef: unknown;
      modelPath: string;
      map: SourceMap;
      destination: string;
      upstreams: readonly { sourceID: string; name: string }[];
      chainBuildText?: PlanChainBuildText;
      boundStorageColumns?: BoundStorageColumns;
      materializePlans?: Readonly<Record<string, MaterializePlan>>;
   },
   downstream: ChainBuildRequest["downstream"],
   view?: ChainBuildRequest["view"],
): Promise<StorageOverStored> {
   const why = (refused: string): StorageOverStored => ({ refused });
   if (!args.chainBuildText) {
      return why("no served copy writes its text over its stored upstreams");
   }
   const standIns: StoredInDestination["upstreams"][number][] = [];
   for (const [i, u] of args.upstreams.entries()) {
      // As bound, when the package binds its table: the plan is then
      // proven over the table's real types. Else as its build writes them.
      const columns =
         args.boundStorageColumns?.(u.sourceID, args.destination) ??
         args.materializePlans?.[u.sourceID]?.storedColumns ??
         storedColumnsOf(args.map.node(u.sourceID)?.def);
      if (columns === undefined) {
         return why(
            `its upstream '${u.name}' is not a query whose output columns a stored table holds`,
         );
      }
      // A pair table is read with its join put back: its build relies on
      // the leaf key checks the table's build recorded (pair_leaf_gate.ts).
      const plan = args.materializePlans?.[u.sourceID];
      const leafKeys =
         plan && (plan.pair || plan.pairBlocks)
            ? pairLeafContractKeys(plan)
            : [];
      standIns.push({
         sourceID: u.sourceID,
         handle: `publisher_stand_in_${i}`,
         columns,
         ...(leafKeys.length > 0 ? { pairLeafKeys: leafKeys } : {}),
      });
   }
   const request: ChainBuildRequest = {
      downstream,
      destination: { name: args.destination, schema: "main" },
      upstreams: args.upstreams.map((u, i) =>
         standInUpstream({
            handle: standIns[i].handle,
            name: u.name,
            sourceID: u.sourceID,
            destination: args.destination,
            columns: standIns[i].columns,
         }),
      ),
      ...(view ? { view } : {}),
   };
   const text = args.chainBuildText(request, {
      modelPath: args.modelPath,
      modelDef: args.modelDef,
      ...(args.materializePlans
         ? { materializePlans: args.materializePlans }
         : {}),
   });
   if (text === undefined) return why("its model does not declare it");
   if ("declined" in text) return why(text.declined);
   try {
      const { runtime, model } = await compileInMemory(
         text.files,
         text.entry,
         new FixedConnectionMap(
            new Map([[text.connection, destinationStandIn(text.connection)]]),
            text.connection,
         ),
      );
      const source = plannedSources(
         await runtime.getBuildTargets(model, {
            virtualMap: text.virtualMap as Map<string, Map<string, string>>,
         }),
      ).find((s) => s.name === text.downstreamName);
      if (!source) return why("its build source is not planned there");
      return {
         source,
         stored: {
            files: [...text.files],
            entry: text.entry,
            downstreamName: text.downstreamName,
            connection: text.connection,
            rerootedSpans: text.rerootedSpans.map((s) => ({ ...s })),
            // Only those it re-rooted: an extension of one reads it.
            upstreams: standIns.filter((_, i) =>
               text.rerooted.includes(args.upstreams[i].name),
            ),
         },
      };
   } catch {
      // The compiler's text names the server's files, so it is never put in
      // a reason a caller reads.
      return why("its build over their tables does not compile there");
   }
}

/**
 * A stored upstream a plan proves a build over before any table exists: an
 * entry naming a stand-in table `handle` in `destination` that holds
 * `columns`, read as the source `name` (`sourceID`).
 */
export function standInUpstream(u: {
   handle: string;
   name: string;
   sourceID: string;
   destination: string;
   columns: readonly { name: string; type: string }[];
}): ChainBuildRequest["upstreams"][number] {
   return {
      entry: {
         sourceEntityId: u.handle,
         sourceName: u.name,
         physicalTableName: u.handle,
         connectionName: u.destination,
         storageDestinationName: u.destination,
         schema: u.columns.map((c) => ({ ...c })),
      },
      names: { [u.name]: [u.sourceID] },
   };
}

/**
 * The columns a `storage=` table of a query-shaped source holds, as its build
 * writes them: each output field that is a column, typed as DuckDB stores
 * it. Undefined for a source that is not a query, or an output a stored
 * table does not carry as one column (a nest, a record).
 */
export function storedColumnsOf(
   def: unknown,
): { name: string; type: string }[] | undefined {
   const d = def as { type?: unknown; fields?: unknown } | undefined;
   // A query's or a `.sql()` source's output: what its table holds.
   if (
      (d?.type !== "query_source" && d?.type !== "sql_select") ||
      !Array.isArray(d.fields)
   ) {
      return undefined;
   }
   const out: { name: string; type: string }[] = [];
   for (const f of d.fields as {
      name?: unknown;
      as?: unknown;
      type?: unknown;
      e?: unknown;
      join?: unknown;
      numberType?: unknown;
   }[]) {
      // A dimension its `extend` computes, a join or a view is not a column.
      if (f.e !== undefined || f.join !== undefined || f.type === "turtle") {
         continue;
      }
      const name = String(f.as ?? f.name ?? "");
      const type = storedTypeOf(f.type, f.numberType);
      if (!name) continue;
      if (type === undefined) return undefined;
      out.push({ name, type });
   }
   return out.length > 0 ? out : undefined;
}

/** The DuckDB type a `storage=` build writes a Malloy type as. */
function storedTypeOf(type: unknown, numberType: unknown): string | undefined {
   switch (type) {
      case "string":
         return "VARCHAR";
      case "number":
         return numberType === "integer" ? "BIGINT" : "DOUBLE";
      case "boolean":
         return "BOOLEAN";
      case "date":
         return "DATE";
      case "timestamp":
         return "TIMESTAMP";
      case "timestamptz":
         return "TIMESTAMP WITH TIME ZONE";
      default:
         return undefined;
   }
}
