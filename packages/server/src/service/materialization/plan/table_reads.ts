// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What one planned table's definition reads ({@link TableReads}), and the
 * plan's edges derived from it: the structural read set, walked once per
 * compiled source, is what narrows Malloy's own target edges
 * ({@link targetUpstreams}) and what adds the edges those targets leave out
 * ({@link withReadEdges}). The persist leg's edges are the other source:
 * each persisted source's nearest stored upstreams, a walk that stops at the
 * first stored source on a path (`nearestPersistUpstreams`).
 *
 * It is structural, so it over-reports: Malloy prunes a join no field of the
 * build uses. The build SQL (`buildReadsTable`) stays the authority for
 * whether a build actually reads a table, and a `#(materialize)` table's
 * read edge is added only where it does.
 *
 * Pure.
 */

import type { BuildTarget, PersistSource } from "@malloydata/malloy";
import {
   plannedModelDefOf,
   sourceDefOf,
} from "../../governance/ir/compiled_model";
import type { SourceBuild } from "../domain/compiled_build_plan";
import { authorModelOfGenerated } from "../domain/table_name";
import { mkSourceID, parseSourceID } from "../../core/source_identity";
import { reachableSourceIDs } from "../text/source_map";

interface TableReads {
   /**
    * Every sourceID its definition reaches ({@link reachableSourceIDs}), or
    * undefined when the definition cannot be read.
    */
   readonly reached: ReadonlySet<string> | undefined;
}

/** Each compiled source's reads: a compiled source never changes. */
const readsBySource = new WeakMap<PersistSource, TableReads>();

function tableReadsOf(source: PersistSource): TableReads {
   let reads = readsBySource.get(source);
   if (!reads) {
      reads = { reached: reachedBy(source) };
      readsBySource.set(source, reads);
   }
   return reads;
}

function reachedBy(source: PersistSource): Set<string> | undefined {
   try {
      const def = sourceDefOf(source as unknown as { _sourceDef: unknown });
      if (def === undefined || def === null) return undefined;
      return reachableSourceIDs(
         [def],
         plannedModelDefOf(source as { _model?: { _modelDef?: unknown } }),
      );
   } catch {
      return undefined;
   }
}

/**
 * The upstream sources `source` reads, of those its target depends on. Malloy
 * groups same-SQL sources into one target and gives each target the union of
 * its sources' upstream targets, so a target's dependency holds every source
 * of the upstream target, every same-SQL twin alike. Each
 * upstream target is narrowed to the sources `source`'s own definition reaches;
 * an upstream target none of whose sources it is seen to reach keeps every
 * source, so an edge is never lost to a walk that could not read the
 * definition.
 */
export function targetUpstreams(
   source: PersistSource,
   target: BuildTarget,
): string[] {
   const { reached } = tableReadsOf(source);
   return target.dependsOn.flatMap((upstream) => {
      const ids = upstream.sources.map((s) => s.sourceID);
      if (reached === undefined) return ids;
      const read = ids.filter((id) => reached.has(id));
      return read.length > 0 ? read : ids;
   });
}

/**
 * The author's sourceID a source declared in a generated file stands for: a
 * build copy (`daily@m.malloy.1.materialize-build.malloy`) or a chain copy
 * (`counts@c.malloy.m.malloy.0.materialize-chain.malloy`) declares the
 * author's source again, re-rooted on its build source, so reaching it reads
 * that source's table. Any other sourceID is unchanged.
 */
function authorSourceIDOf(sourceID: string): string {
   const parsed = parseSourceID(sourceID);
   if (!parsed) return sourceID;
   const slash = parsed.url.lastIndexOf("/");
   const file = parsed.url.slice(slash + 1);
   const author = authorModelOfGenerated(file);
   return author === undefined || author === file
      ? sourceID
      : mkSourceID(parsed.name, parsed.url.slice(0, slash + 1) + author);
}

/**
 * The planned upstreams among `reached`, each named as planned: a sourceID
 * declared in a generated file reads as its author's
 * ({@link authorSourceIDOf}). A stored parent's build copy, and a joined
 * stored side's, import their build sources from generated files, so a
 * downstream that reads the parent reaches the side only there.
 */
function plannedReads(
   reached: ReadonlySet<string> | undefined,
   upstreamIDs: ReadonlySet<string>,
): string[] {
   return [
      ...new Set(
         [...(reached ?? [])].map((id) =>
            upstreamIDs.has(id) ? id : authorSourceIDOf(id),
         ),
      ),
   ].filter((id) => upstreamIDs.has(id));
}

/** A planned table, as {@link withReadEdges} reads it. */
interface EdgedTable {
   kind: string;
   source: PersistSource;
   overStoredBase?: { upstreamSourceIDs?: readonly string[] };
   materialize?: unknown;
}

/**
 * `builds` with the edges Malloy's targets leave out, each appended after the
 * edges a source already has:
 *
 * - **A downstream's.** A persisted view's or named query's build source or a
 *   rollup (`kind` `view` or `rollup`) reads every planned table its
 *   definition reaches, and any table, whatever its kind, reads each
 *   upstream its build reads over (`overStoredBase`). A rollup built over
 *   stored tables reads only those (rollup_compile.ts records the ones its
 *   build SQL reads), so a stored source it only joins is no edge. Their
 *   companions are compiled over the author's files with the source-level
 *   `#@` lines blanked, so Malloy's own targets name no upstream for them.
 *   An extension that only inherits `#@ persist` has no table, so its
 *   definition reaches no planned source for it, and the upstream is the one
 *   it is a chain over.
 * - **A `#(materialize)` table's.** It reads every planned table its
 *   definition reaches whose table its build reads (`readsTable`, the build
 *   SQL rendered with that table in its manifest). A `#(materialize)` source
 *   over a `#@ persist` source inherits its persist and compiles to the same
 *   SQL, so Malloy files both into one target and keeps only the
 *   dependencies they share, dropping a persisted source the
 *   `#(materialize)` build alone reads through an inlined join. A reference
 *   join, which only its read applies, and an inlined `#(materialize)`
 *   source, whose warehouse SQL the build inlines, are reached but not read,
 *   so they add no edge.
 *
 * An upstream is a table of another kind: nothing reads a view's or a
 * rollup's table. A definition that cannot be read adds no edge. The edges
 * say what a table's rows are computed from, which a run orders by
 * (`sourcesInDependencyOrder`) and a host walks for a rerun's upstream
 * closure.
 *
 * A `#(materialize)` candidate is probed with the table's other edges'
 * tables in the manifest too, then each one found is probed again with the
 * others found beside them, as a real build's manifest holds them all: a
 * persisted source built over another (`pb` over `pc`) is read in its
 * place, so the render falls through to `pc`'s table only while `pb`'s is
 * missing. Same-placement twins it reaches (one compiler key, one place)
 * all keep their edges: a run fills the key with whichever reached twin's
 * entry it files last (`fileForCompiler`), so the build may read any of
 * them, and an edge to each only orders the run and bounds the table's
 * freshness.
 */
export function withReadEdges<T extends EdgedTable>(
   builds: readonly SourceBuild[],
   tables: Readonly<Record<string, T | undefined>>,
   readsTable: (
      table: T,
      upstreamID: string,
      reads: readonly string[],
   ) => boolean,
): SourceBuild[] {
   const upstreamIDs = new Set(
      Object.entries(tables).flatMap(([id, table]) =>
         table && table.kind !== "view" && table.kind !== "rollup" ? [id] : [],
      ),
   );
   const downstream = new Map<string, string[]>();
   const downstreamEdgesOf = (sourceID: string): string[] => {
      let found = downstream.get(sourceID);
      if (found !== undefined) return found;
      const table = tables[sourceID];
      const over = table?.overStoredBase?.upstreamSourceIDs ?? [];
      // A rollup built over stored tables reads exactly those its build SQL
      // reads (`upstreamSourceIDs`), not every one its definition reaches.
      const overStoredRollup = table?.kind === "rollup" && over.length > 0;
      const reached =
         table &&
         !overStoredRollup &&
         (table.kind === "view" || table.kind === "rollup")
            ? tableReadsOf(table.source).reached
            : undefined;
      found = [...new Set([...(reached ?? []), ...over])]
         .filter((id) => id !== sourceID && upstreamIDs.has(id))
         .sort();
      downstream.set(sourceID, found);
      return found;
   };
   // By sourceID and the edges it already has: a source listed in two
   // builds with other edges is probed against each.
   const materialized = new Map<string, string[]>();
   const materializeEdgesOf = (
      sourceID: string,
      reads: readonly string[],
   ): string[] => {
      const key = JSON.stringify([sourceID, reads]);
      let found = materialized.get(key);
      if (found !== undefined) return found;
      const table = tables[sourceID];
      const first =
         table?.materialize === undefined
            ? []
            : plannedReads(
                 tableReadsOf(table.source).reached,
                 upstreamIDs,
              ).filter(
                 (id) =>
                    id !== sourceID &&
                    !reads.includes(id) &&
                    readsTable(table, id, reads),
              );
      const read =
         table === undefined || first.length < 2
            ? first
            : first.filter((id) =>
                 readsTable(table, id, [
                    ...reads,
                    ...first.filter((other) => other !== id),
                 ]),
              );
      found = [...read].sort();
      materialized.set(key, found);
      return found;
   };
   const appended = (
      reads: readonly string[],
      edges: readonly string[],
   ): readonly string[] => {
      const added = edges.filter((id) => !reads.includes(id));
      return added.length > 0 ? [...reads, ...added] : reads;
   };
   return builds.map((build) => {
      let changed = false;
      const dependsOn: Record<string, string[]> = {};
      for (const [sourceID, reads] of Object.entries(build.dependsOn)) {
         const withDownstream = appended(reads, downstreamEdgesOf(sourceID));
         const all = appended(
            withDownstream,
            materializeEdgesOf(sourceID, withDownstream),
         );
         if (all !== reads) changed = true;
         dependsOn[sourceID] = all as string[];
      }
      return changed ? { ...build, dependsOn } : build;
   });
}
