// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the planner records for the freshness checks (freshness_checks.ts),
 * read where the compiled sources exist so the facts cross the
 * package-load worker as data: each planned table's own declaration, the
 * rollups that follow a stored base, each stored reader's links to the
 * stored tables it is built from, and the extensions served from a base's
 * table that write freshness keys of their own.
 *
 * A link is read off the plan's edges (`SourceBuild.dependsOn`), classified
 * by walking the reader's base chain (`sourceBaseEdge`):
 *
 *  - **certain**: the upstream is on the reader's `extend` or rename chain,
 *    so the reader is built directly on the stored table;
 *  - **structural**: the chain reaches the upstream only through a query (a
 *    view, a named query, an inline pipeline), the reader is a persisted
 *    view or named query, or the reader is a rollup reading a table other
 *    than its base (its join);
 *  - **no link**: an edge the base chain does not reach, which is a join. A
 *    reference join reads at query time, and an inlined join inlines the
 *    joined source's warehouse SQL, so neither builds the reader from the
 *    joined stored table.
 *
 * A rollup's edge to its own stored base is no link either: the rollup
 * follows that table.
 */

import { SourceMap } from "../text/source_map";
import { plannedModelDefOf } from "../../governance/ir/compiled_model";
import { sourceBaseEdge } from "../../governance/ir/source_graph";
import type { SourceBuild } from "../domain/compiled_build_plan";
import type { ServedThroughFreshness } from "../domain/compiled_build_plan";
import type { TablePlan } from "../domain/table_plans";
import type { DeclaredFreshness } from "../domain/freshness";
import { ownFreshness } from "./plan_layers";
import type {
   BaseChainHop,
   FreshnessFacts,
   FreshnessLink,
} from "../domain/freshness_facts";

/**
 * The generated `#(materialize)` files' suffix on a sourceID's URL
 * (`model.malloy.0.materialize-build.malloy`, COMPANION_SUFFIXES in
 * domain/table_name.ts).
 */
const GENERATED_MATERIALIZE = /(\.\d+)?\.materialize(-build|-level)?\.malloy$/;

/** The author's sourceID a generated copy's sourceID stands for. */
function authorIdOf(sourceID: string): string {
   return sourceID.replace(GENERATED_MATERIALIZE, "");
}

/** How many hops a base chain is walked at most. */
const MAX_CHAIN = 64;

/**
 * The facts over a compiled plan's tables, its build edges and its
 * served-through sources. A definition that cannot be read records no link.
 */
export function freshnessFactsOf(
   tables: Readonly<Record<string, TablePlan>>,
   builds: readonly SourceBuild[],
   servedThrough: Readonly<Record<string, ServedThroughFreshness>> = {},
   /** The planned sources' entries' names, by sourceID. */
   names: Readonly<Record<string, string>> = {},
): FreshnessFacts {
   const facts: FreshnessFacts = {
      declared: {},
      follows: {},
      links: {},
      extensions: [],
   };
   for (const [id, table] of Object.entries(tables)) {
      const declared = declaredOf(table);
      if (declared) facts.declared[id] = declared;
      const base = table.rollup?.baseSourceID;
      // Its base's own table, or the stored table an extension base is
      // served through.
      const owner =
         base === undefined || tables[base] !== undefined
            ? base
            : servedThrough[base]?.owner;
      if (owner !== undefined && tables[owner] !== undefined) {
         facts.follows[id] = owner;
      }
   }
   for (const build of builds) {
      for (const [id, upstreams] of Object.entries(build.dependsOn)) {
         const table = tables[id];
         if (!table || upstreams.length === 0) continue;
         const chain = table.kind === "rollup" ? undefined : chainOf(table);
         const links: FreshnessLink[] = [];
         for (const upstream of new Set(upstreams)) {
            if (upstream === id || tables[upstream] === undefined) continue;
            const link = linkOf(table, upstream, chain, facts.follows[id]);
            if (link) links.push(link);
         }
         if (links.length > 0) {
            facts.links[id] = [...(facts.links[id] ?? []), ...links];
         }
      }
   }
   for (const [id, served] of Object.entries(servedThrough)) {
      const keys = served.freshness ? keysOf(served.freshness) : [];
      facts.extensions.push({
         name: served.name ?? id,
         ...(served.modelPath ? { model: served.modelPath } : {}),
         table: names[served.owner] ?? served.owner,
         keys,
      });
   }
   return facts;
}

/** A table's own declaration, when it writes any key. */
function declaredOf(table: TablePlan): DeclaredFreshness | undefined {
   let own: DeclaredFreshness;
   try {
      own = table.rollup
         ? (table.rollup.freshness ?? {})
         : ownFreshness(table.source);
   } catch {
      return undefined;
   }
   return Object.keys(own).length > 0 ? own : undefined;
}

/** The freshness keys a declaration writes, as `freshness.window`. */
function keysOf(d: DeclaredFreshness): string[] {
   return (["window", "max", "fallback"] as const)
      .filter((k) => d[k] !== undefined)
      .map((k) => `freshness.${k}="${d[k]}"`);
}

/** One edge's link, or undefined when it is none (a join, or a rollup's base). */
function linkOf(
   table: TablePlan,
   upstream: string,
   chain: ReadonlyMap<string, boolean> | undefined,
   /** The stored table a rollup follows, when it follows one. */
   followed: string | undefined,
): FreshnessLink | undefined {
   if (table.kind === "rollup") {
      if (upstream === table.rollup.baseSourceID || upstream === followed) {
         return undefined;
      }
      return { upstream, certain: false };
   }
   if (table.kind === "view") return { upstream, certain: false };
   const certain = chain?.get(upstream);
   return certain === undefined ? undefined : { upstream, certain };
}

/**
 * A planned source's base chain, hop by hop, from its own definition: each
 * source reached, and whether the hop passes through a query. Read at plan
 * (build_plan.ts, `plannedFacts`) and carried on the table plan
 * (`baseChain`). Undefined when it has no base or cannot be read.
 */
export function baseChainOf(
   def: unknown,
   modelDef: unknown,
): BaseChainHop[] | undefined {
   const hops: BaseChainHop[] = [];
   walkHops(def, modelDef, hops);
   return hops.length > 0 ? hops : undefined;
}

/**
 * The sourceIDs on a table's base chain, each with whether every hop to it
 * is an `extend` or rename (true) or one passes through a query (false).
 * From the planned source's chain (`baseChain`), and for a `#(materialize)`
 * table from its author's definition too, whose chain the generated build
 * source may not carry.
 */
function chainOf(table: TablePlan): Map<string, boolean> {
   const out = new Map<string, boolean>();
   // A `#(materialize)` table's planned source is its generated build
   // source, a query over the generated copy of the author's source: that
   // first hop is the generator's, not the author's, so it leaves the link
   // certain.
   addChain(table.baseChain ?? [], out, table.materialize !== undefined);
   const author = table.materialize?.sourceID;
   if (author === undefined) return out;
   try {
      const modelDef = plannedModelDefOf(table.source);
      const def = SourceMap.of(modelDef).node(author)?.def;
      if (def) {
         const hops: BaseChainHop[] = [];
         walkHops(def, modelDef, hops);
         addChain(hops, out, false);
      }
   } catch {
      // Unreadable: no start from it.
   }
   return out;
}

/** Each hop's sourceID into `out`, with whether every hop to it is certain. */
function addChain(
   hops: readonly BaseChainHop[],
   out: Map<string, boolean>,
   generatedStart: boolean,
): void {
   let certain = true;
   hops.forEach((hop, i) => {
      if (hop.query && !(generatedStart && i === 0)) certain = false;
      if (!hop.sourceID) return;
      // A generated copy stands for its author's source, whose sourceID
      // the plan's edges name.
      for (const id of new Set([hop.sourceID, authorIdOf(hop.sourceID)])) {
         // A certain reach wins over a structural one.
         if (!out.has(id) || (certain && !out.get(id))) out.set(id, certain);
      }
   });
}

/** The hops of the base chain from `start`, at most MAX_CHAIN. */
function walkHops(
   start: unknown,
   modelDef: unknown,
   hops: BaseChainHop[],
): void {
   let at = start;
   const seen = new Set<unknown>();
   for (let hop = 0; hop < MAX_CHAIN && at && !seen.has(at); hop++) {
      seen.add(at);
      let edge: ReturnType<typeof sourceBaseEdge>;
      try {
         edge = sourceBaseEdge(at, modelDef);
      } catch {
         return;
      }
      if (!edge) return;
      if (typeof edge.sourceID === "string" && edge.sourceID.length > 0) {
         hops.push({ sourceID: edge.sourceID, query: edge.hop === "query" });
      } else if (edge.hop === "query") {
         // A query hop to no named source still makes later hops structural.
         hops.push({ sourceID: "", query: true });
      }
      at = edge.def;
   }
}
