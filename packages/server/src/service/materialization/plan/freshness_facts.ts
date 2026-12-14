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
import {
   plannedModelDefOf,
   sourceDefOf,
} from "../../governance/ir/compiled_model";
import { sourceBaseEdge } from "../../governance/ir/source_graph";
import type { SourceBuild } from "../domain/compiled_build_plan";
import type { ServedThroughFreshness } from "../domain/compiled_build_plan";
import type { TablePlan } from "../domain/table_plans";
import type { DeclaredFreshness } from "../domain/freshness";
import { ownFreshness } from "./plan_layers";
import type { FreshnessFacts, FreshnessLink } from "../domain/freshness_facts";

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
      if (base !== undefined && tables[base] !== undefined) {
         facts.follows[id] = base;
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
            const link = linkOf(table, upstream, chain);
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
): FreshnessLink | undefined {
   if (table.kind === "rollup") {
      if (upstream === table.rollup.baseSourceID) return undefined;
      return { upstream, certain: false };
   }
   if (table.kind === "view") return { upstream, certain: false };
   const certain = chain?.get(upstream);
   return certain === undefined ? undefined : { upstream, certain };
}

/**
 * The sourceIDs on a table's base chain, each with whether every hop to it
 * is an `extend` or rename (true) or one passes through a query (false).
 * Walked from the planned source's definition, and for a `#(materialize)`
 * table from its author's definition too, whose chain the generated build
 * source may not carry.
 */
function chainOf(table: TablePlan): Map<string, boolean> {
   const out = new Map<string, boolean>();
   let modelDef: unknown;
   try {
      modelDef = plannedModelDefOf(
         table.source as { _model?: { _modelDef?: unknown } },
      );
   } catch {
      return out;
   }
   const starts: unknown[] = [];
   try {
      starts.push(sourceDefOf(table.source as { _sourceDef: unknown }));
   } catch {
      // Unreadable: no start from it.
   }
   const author = table.materialize?.sourceID;
   if (author !== undefined) {
      try {
         const def = SourceMap.of(modelDef).node(author)?.def;
         if (def) starts.push(def);
      } catch {
         // Unreadable: no start from it.
      }
   }
   // A `#(materialize)` table's planned source is its generated build
   // source, a query over the generated copy of the author's source: that
   // first hop is the generator's, not the author's, so it leaves the link
   // certain.
   const generatedStart = table.materialize !== undefined;
   starts.forEach((start, i) =>
      walk(start, modelDef, out, generatedStart && i === 0),
   );
   return out;
}

function walk(
   start: unknown,
   modelDef: unknown,
   out: Map<string, boolean>,
   generatedStart: boolean,
): void {
   let at = start;
   let certain = true;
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
      if (edge.hop === "query" && !(generatedStart && hop === 0)) {
         certain = false;
      }
      if (typeof edge.sourceID === "string" && edge.sourceID.length > 0) {
         // A generated copy stands for its author's source, whose sourceID
         // the plan's edges name.
         for (const id of new Set([edge.sourceID, authorIdOf(edge.sourceID)])) {
            // A certain reach wins over a structural one.
            if (!out.has(id) || (certain && !out.get(id))) out.set(id, certain);
         }
      }
      at = edge.def;
   }
}
