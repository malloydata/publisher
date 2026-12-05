// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The two query-time refusals of a query an extract's copy answers
 * differently from live (docs/extracts.md, "Targets, and running them" and
 * "The EXTRACT_* errors"), each decided from the caller's compiled query,
 * never from its text:
 *
 * - **A refinement's `where:`** (`run: q + { where: … }`, `run: s -> v + {
 *   where: … }`) may name only outputs that are plain projections of a
 *   same-named source field ({@link ExtractQueryShape.whereable}); anything
 *   else is 400 `EXTRACT_REFINEMENT_REFUSED`. A call is told by the
 *   compiler's own record of it: the compiled query's `location` is the
 *   named query target's declaration, or its name the generated query a view
 *   target's call is re-rooted on, which no caller may write. The
 *   refinement's conditions are the final stage's filters beyond the
 *   target's own.
 * - **A `timezone:` query** (its own, on any stage, or its head source's)
 *   that reads a copy's zone-dependent output, through any field, join or
 *   query-shaped source that reads it, is 400 `EXTRACT_TIMEZONE_REFUSED`,
 *   naming the field.
 *
 * Both fail closed: a target whose shape could not be read admits no
 * refinement `where:`, and holds every column zone-dependently.
 *
 * Pure.
 */

import type { ModelDef } from "@malloydata/malloy";
import {
   ExtractRefinementRefusedError,
   ExtractTimezoneRefusedError,
   type ExtractDeclaredBy,
} from "../../errors";
import { extractTargetTableOf } from "./extract_scan";
import {
   fieldOf,
   fieldPathsIn,
   outputNameOf,
   pipelineOf,
   queryFieldsOf,
   structOf,
   type ExtractQueryShape,
} from "./extract_target_shape";

type Node = Record<string, unknown>;

const isNode = (v: unknown): v is Node =>
   typeof v === "object" && v !== null && !Array.isArray(v);

/** An extract's target, as a query's checks read it. */
export interface ExtractQueryTarget {
   declaredBy: ExtractDeclaredBy;
   /** The managed connection it extracts into. */
   connection: string;
   /** Its table name there, lower case. */
   table: string;
   kind: "query" | "view" | "source";
   /** A named query target's declaration: its file URL and 0-based line. */
   queryAt?: { url: string; line: number };
   /** A view target's generated query, which its calls are re-rooted on. */
   generatedQuery?: string;
   /** What its copy holds; undefined when it could not be read. */
   shape?: ExtractQueryShape;
}

/** A compiled `location`'s file and start line. */
function startOf(location: unknown): { url: string; line: number } | undefined {
   if (!isNode(location) || typeof location.url !== "string") return undefined;
   const range = isNode(location.range) ? location.range : undefined;
   const start = range && isNode(range.start) ? range.start : undefined;
   return typeof start?.line === "number"
      ? { url: location.url, line: start.line }
      : undefined;
}

/**
 * The target `query` calls, and the definition it calls in `modelDef`: by
 * the compiler's own record of the call (the named query target's
 * declaration as the query's location, or the generated query a view call
 * is re-rooted on as its name), or, for a call through an alias or another
 * definition that records neither, by what it compiled to: a query whose
 * head is a target's copy and whose first stage outputs exactly the
 * target's outputs, as the target's re-root does, is that target's output
 * however it was named.
 */
function calledTarget(
   query: Node,
   modelDef: Pick<ModelDef, "contents">,
   targets: readonly ExtractQueryTarget[],
): { target: ExtractQueryTarget; def: Node | undefined } | undefined {
   const at = startOf(query.location);
   const name = typeof query.name === "string" ? query.name : undefined;
   for (const t of targets) {
      if (t.kind === "view" && t.generatedQuery && name === t.generatedQuery) {
         return { target: t, def: structOf(t.generatedQuery, modelDef) };
      }
      if (
         t.kind === "query" &&
         t.queryAt &&
         at &&
         at.url === t.queryAt.url &&
         at.line === t.queryAt.line
      ) {
         // The definition the call compiled from: the model's query declared there.
         const def = Object.values(
            modelDef.contents as Record<string, unknown>,
         ).find((d) => {
            if (!isNode(d) || d.type !== "query") return false;
            const s = startOf(d.location);
            return s?.url === at.url && s.line === at.line;
         });
         return { target: t, def: isNode(def) ? def : undefined };
      }
   }
   const head = structOf(query.structRef, modelDef);
   const copy = head ? copyTarget(head, targets) : undefined;
   if (!copy || copy.kind === "source" || !copy.shape) return undefined;
   const first = pipelineOf(query)[0];
   const outputs = queryFieldsOf(first).map((f) =>
      f.type === "fieldref" &&
      Array.isArray(f.path) &&
      f.path.length === 1 &&
      typeof f.path[0] === "string"
         ? f.path[0]
         : undefined,
   );
   const same =
      first?.type === "project" &&
      outputs.length === copy.shape.outputs.length &&
      outputs.every((o, i) => o === copy.shape!.outputs[i]);
   return same ? { target: copy, def: undefined } : undefined;
}

/**
 * Refuse a refinement of an extract target's call whose `where:` names an
 * output that is not a plain projection of a same-named source field.
 * Nothing for a query that calls no target, or refines one without a
 * `where:`.
 */
export function assertRefinementWhere(
   query: unknown,
   modelDef: Pick<ModelDef, "contents"> | undefined,
   targets: readonly ExtractQueryTarget[],
): void {
   if (!isNode(query) || !modelDef || targets.length === 0) return;
   const called = calledTarget(query, modelDef, targets);
   if (!called) return;
   const own = pipelineOf(called.def);
   // The refinement refines the target's final stage; a later stage
   // (`-> { … }`) is its own query and always compiles.
   const index = Math.max(own.length - 1, 0);
   const ownFilters = Array.isArray(own[index]?.filterList)
      ? (own[index].filterList as unknown[]).length
      : 0;
   const stage = pipelineOf(query)[index];
   const filters = Array.isArray(stage?.filterList)
      ? (stage.filterList as unknown[]).slice(ownFilters)
      : [];
   if (filters.length === 0) return;
   const { target } = called;
   const whereable = target.shape?.whereable;
   const subject =
      target.kind === "view"
         ? `${target.declaredBy.sourceName} -> ${target.declaredBy.viewName}`
         : (target.declaredBy.queryName ?? "");
   for (const filter of filters) {
      const e = isNode(filter) ? filter.e : undefined;
      for (const path of fieldPathsIn(e)) {
         const name = path.join(".");
         if (path.length === 1 && whereable?.has(path[0])) continue;
         const output = target.shape?.outputs.includes(path[0]);
         throw new ExtractRefinementRefusedError(
            !whereable
               ? `its where: on ${name} cannot be checked against ${subject}'s outputs, which could not be read; filter in a later stage (${subject} -> { where: … }) instead`
               : path.length !== 1 || !output
                 ? `its where: names ${name}, which ${subject} does not output as a plain projection of a source field of that name; filter in a later stage (${subject} -> { where: … }) instead`
                 : `its where: names ${name}, which ${subject} outputs as something other than ${target.shape!.head}'s ${name} (a measure, its own definition, or another value under that name), so it would filter the stored output where live filters ${target.shape!.head}'s rows; filter in a later stage (${subject} -> { where: … }) instead`,
            target.declaredBy,
         );
      }
   }
}

/** Whether `query` sets `timezone:`: on any stage, a nested one included, or on its head source. */
function setsTimezone(query: Node, head: Node | undefined): boolean {
   if (typeof head?.queryTimezone === "string") return true;
   const segments = (q: Node): boolean =>
      pipelineOf(q).some(
         (s) =>
            typeof s.queryTimezone === "string" ||
            queryFieldsOf(s).some((f) => f.type === "turtle" && segments(f)),
      );
   return segments(query);
}

/** The target whose copy `struct` is, when it is one. */
function copyTarget(
   struct: Node,
   targets: readonly ExtractQueryTarget[],
): ExtractQueryTarget | undefined {
   if (struct.type !== "table" || typeof struct.name !== "string") {
      return undefined;
   }
   const colon = struct.name.indexOf(":");
   if (colon < 0) return undefined;
   const connection = struct.name.slice(0, colon);
   const table = extractTargetTableOf(
      connection,
      struct.name
         .slice(colon + 1)
         .split(".")
         .map((p) => p.replace(/^"|"$/g, ""))
         .join("."),
   );
   if (table === undefined) return undefined;
   return targets.find((t) => t.connection === connection && t.table === table);
}

/**
 * The first zone-dependent copy column the field `path` names in `struct`
 * reads, through its dimensions, joins and query-shaped sources.
 */
function zoneDependentRead(
   struct: Node | undefined,
   path: readonly string[],
   modelDef: Pick<ModelDef, "contents">,
   targets: readonly ExtractQueryTarget[],
   seen: Set<string>,
   depth = 0,
): { target: ExtractQueryTarget; field: string } | undefined {
   if (!struct || depth > 64 || path.length === 0) return undefined;
   let at: Node | undefined = struct;
   for (const part of path.slice(0, -1)) {
      at = fieldOf(at, part);
      if (!at || !Array.isArray(at.fields)) return undefined;
   }
   const name = path[path.length - 1];
   const key = `${String(at.name ?? "")}\u0000${JSON.stringify(at.location ?? "")}\u0000${name}`;
   if (seen.has(key)) return undefined;
   seen.add(key);
   const copy = copyTarget(at, targets);
   if (copy) {
      const zoned = copy.shape ? copy.shape.zoneDependent.has(name) : true;
      return zoned ? { target: copy, field: name } : undefined;
   }
   const field = fieldOf(at, name);
   if (!field) return undefined;
   if (field.e !== undefined) {
      for (const p of fieldPathsIn(field.e)) {
         const hit = zoneDependentRead(
            at,
            p,
            modelDef,
            targets,
            seen,
            depth + 1,
         );
         if (hit) return hit;
      }
      return undefined;
   }
   if (at.type === "query_source" && isNode(at.query)) {
      return outputRead(
         at.query,
         pipelineOf(at.query).length - 1,
         name,
         modelDef,
         targets,
         seen,
         depth + 1,
      );
   }
   return undefined;
}

/** The first zone-dependent copy column stage `index` of `query` reads to output `name`. */
function outputRead(
   query: Node,
   index: number,
   name: string,
   modelDef: Pick<ModelDef, "contents">,
   targets: readonly ExtractQueryTarget[],
   seen: Set<string>,
   depth: number,
): { target: ExtractQueryTarget; field: string } | undefined {
   if (index < 0 || depth > 64) return undefined;
   const head = structOf(query.structRef, modelDef);
   const qf = queryFieldsOf(pipelineOf(query)[index]).find(
      (f) => outputNameOf(f) === name,
   );
   if (!qf) return undefined;
   const reads: string[][] =
      qf.type === "fieldref" && Array.isArray(qf.path)
         ? [qf.path as string[]]
         : fieldPathsIn(qf.e);
   for (const p of reads) {
      const hit =
         index === 0
            ? zoneDependentRead(head, p, modelDef, targets, seen, depth + 1)
            : outputRead(
                 query,
                 index - 1,
                 p[0],
                 modelDef,
                 targets,
                 seen,
                 depth + 1,
              );
      if (hit) return hit;
   }
   return undefined;
}

/**
 * The first zone-dependent copy column `query`'s answer reads: each output
 * of its final stage, followed down its stages, and every stage's filters
 * and nested queries, each read against that stage's input.
 */
function queryRead(
   query: Node,
   modelDef: Pick<ModelDef, "contents">,
   targets: readonly ExtractQueryTarget[],
   seen: Set<string>,
): { target: ExtractQueryTarget; field: string } | undefined {
   const pipeline = pipelineOf(query);
   const head = structOf(query.structRef, modelDef);
   /** `path`, read in stage `index`'s input. */
   const input = (index: number, path: string[]) =>
      index === 0
         ? zoneDependentRead(head, path, modelDef, targets, seen)
         : outputRead(query, index - 1, path[0], modelDef, targets, seen, 1);
   const last = pipeline.length - 1;
   for (const qf of queryFieldsOf(pipeline[last])) {
      const name = outputNameOf(qf);
      if (name === undefined || qf.type === "turtle") continue;
      const hit = outputRead(query, last, name, modelDef, targets, seen, 0);
      if (hit) return hit;
   }
   for (let index = 0; index <= last; index++) {
      const segment = pipeline[index];
      const reads = fieldPathsIn(segment.filterList);
      for (const qf of queryFieldsOf(segment)) {
         if (qf.type !== "turtle") continue;
         // A nested query reads the stage's input in its first stage.
         const nested = pipelineOf(qf)[0];
         for (const f of queryFieldsOf(nested)) {
            if (f.type === "fieldref" && Array.isArray(f.path)) {
               reads.push(f.path as string[]);
            } else {
               reads.push(...fieldPathsIn(f.e));
            }
         }
         reads.push(...fieldPathsIn(nested?.filterList));
      }
      for (const p of reads) {
         const hit = input(index, p);
         if (hit) return hit;
      }
   }
   return undefined;
}

/**
 * Refuse a query that sets `timezone:` and reads a zone-dependent column of
 * an extract's copy. Nothing for a query that sets none, or reads none.
 */
export function assertTimezoneReads(
   query: unknown,
   modelDef: Pick<ModelDef, "contents"> | undefined,
   targets: readonly ExtractQueryTarget[],
): void {
   if (!isNode(query) || !modelDef || targets.length === 0) return;
   const head = structOf(query.structRef, modelDef);
   if (!setsTimezone(query, head)) return;
   const hit = queryRead(query, modelDef, targets, new Set<string>());
   if (hit) {
      throw new ExtractTimezoneRefusedError(hit.target.declaredBy, hit.field);
   }
}
