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
 *   naming the field, unless every zone it sets is the one the copy was
 *   built in.
 *
 * Both fail closed: a target whose shape could not be read admits no
 * refinement `where:`, and holds every column zone-dependently.
 *
 * Pure.
 */

import { logger } from "../../logger";
import { moveTableReferences } from "../connections/managed_catalog_scope";
import { mayNameSavedTarget, SAVED_TARGETS } from "../core/saved_target";
import type { ModelDef } from "@malloydata/malloy";
import { ParseUtil } from "@malloydata/malloy-tag";
import {
   ExtractRefinementRefusedError,
   ExtractTimezoneRefusedError,
   type ExtractDeclaredBy,
} from "../../errors";
import { sameZone } from "../model/ir/compiled_model";
import { lexAll } from "../core/malloy_lexer_core";
import { extractTargetTableOf, REROOT_MARKER_PREFIX } from "./extract_scan";
import {
   fieldOf,
   fieldsOf,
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

/**
 * What a client's drill reads of a call's answer as live gives it
 * (extract_result_metadata.ts): each output's result metadata, by name, the
 * root's (its filters, whether it is drillable), and the source a drill runs
 * on.
 */
export interface LiveCall {
   outputs: ReadonlyMap<string, unknown>;
   root:
      | {
           filterList?: unknown[];
           drillable?: boolean;
           limit?: unknown;
           orderBy?: unknown;
        }
      | undefined;
   sourceExplore?: string;
   sourceArguments?: unknown;
}

/** An extract's target, as a query's checks read it. */
export interface ExtractQueryTarget {
   declaredBy: ExtractDeclaredBy;
   /** The managed connection it extracts into. */
   connection: string;
   /** Its table name there, lower case. */
   table: string;
   /** The path that its readers' SQL reads; undefined when nothing binds it. */
   address?: string;
   kind: "query" | "view" | "source";
   /** What its copy holds; undefined when it could not be read. */
   shape?: ExtractQueryShape;
   /**
    * A named query target's drill metadata as live gives it
    * (extract_result_metadata.ts); undefined when it could not be read.
    */
   liveCall?: LiveCall;
}

/**
 * `sql` with the address of each extract target in place of the name that a saved
 * model has for it (saved_target.ts). Undefined for SQL that cannot be read.
 */
export async function atAddresses(
   sql: string,
   addressOf: (table: string) => string | undefined,
): Promise<string | undefined> {
   if (!mayNameSavedTarget(sql)) return sql;
   const moved = await moveTableReferences(sql, (parts) => {
      const address =
         parts.length === 2 && parts[0] === SAVED_TARGETS
            ? addressOf(parts[1])
            : undefined;
      return address ? { to: address } : { keep: true };
   });
   return "sql" in moved ? moved.sql : undefined;
}

/**
 * SQL for connection `connectionName`, as a person is shown it: see
 * {@link atAddresses}. Undefined, and logged, where it cannot be made: it is told
 * beside an answer that must not fail for it, and never with a save's name in it.
 */
export async function shownSQL(
   { sql, connectionName }: { sql: string; connectionName: string },
   targets: readonly ExtractQueryTarget[],
): Promise<string | undefined> {
   let why = "it cannot be read";
   try {
      let unbound: string | undefined;
      const shown = await atAddresses(sql, (table) => {
         const target = targets.find(
            (t) => t.connection === connectionName && t.table === table,
         );
         if (target && !target.address) unbound = table;
         return target?.address;
      });
      if (shown !== undefined && !unbound) return shown;
      if (unbound) why = `${unbound} has no address`;
   } catch (error) {
      why = error instanceof Error ? error.message : String(error);
   }
   logger.warn("A query's SQL is left out of its answer", {
      connectionName,
      why,
   });
   return undefined;
}

/** The target a filter marks as its re-root's projection stage, lower case, when it is that marker. */
export function markedTarget(filter: unknown): string | undefined {
   const e = isNode(filter) ? filter.e : undefined;
   if (!isNode(e) || e.node !== "=" || !isNode(e.kids)) return undefined;
   const { left, right } = e.kids as { left?: unknown; right?: unknown };
   if (!isNode(left) || !isNode(right)) return undefined;
   if (left.node !== "stringLiteral" || right.node !== "stringLiteral") {
      return undefined;
   }
   const text = left.literal;
   if (typeof text !== "string" || text !== right.literal) return undefined;
   const prefix = `${REROOT_MARKER_PREFIX} `;
   return text.startsWith(prefix)
      ? text.slice(prefix.length).toLowerCase()
      : undefined;
}

/**
 * Refuse caller text that writes a re-root marker: a string holding
 * {@link REROOT_MARKER_PREFIX}, however it is escaped. Only the extracts
 * compile writes one; a forged one would take a target's live drill
 * metadata onto another query's answer. Fails closed: text that does not
 * lex is read whole.
 */
export function assertNoCallerRerootMarker(text: string): void {
   const tokens = lexAll(text);
   const strings = tokens
      ? tokens
           .filter((t) => t.kind === "other" && /["'`]/.test(t.text))
           .map((t) => t.text)
      : [text];
   for (const raw of strings) {
      const forms = [raw, raw.replaceAll("\\", "")];
      try {
         forms.push(ParseUtil.parseString(raw, raw[0]));
      } catch {
         // Not one string: its raw forms are read.
      }
      if (forms.some((f) => f.toLowerCase().includes(REROOT_MARKER_PREFIX))) {
         throw new ExtractRefinementRefusedError(
            `A query may not write ${REROOT_MARKER_PREFIX}: that marker is the extracts compile's own`,
         );
      }
   }
}

/** A re-root's projection stage, the target it reads, and the filters merged into it. */
interface MarkedStage {
   /** Every target a marker in the stage names, lower case: one, for a re-root. */
   targets: string[];
   /** Every filter of the stage but the marker: a refinement's. */
   refinement: unknown[];
}

/**
 * Every re-root projection stage `root` (a compiled query, or a source)
 * reads, by its marker (extract_scan.ts, `rerootMarker`): in its own
 * pipeline and nested queries, and in every source it reads through its
 * head, a query-shaped source, a join or a view. A refinement (`+ { … }`)
 * merges into the stage, through any alias; a later stage (`-> { … }`)
 * does not, so its filters are its own.
 */
export function markedStagesOf(
   root: Node,
   modelDef: Pick<ModelDef, "contents">,
): MarkedStage[] {
   const out: MarkedStage[] = [];
   const seen = new Set<unknown>();
   const visitQuery = (query: Node) => {
      if (seen.has(query)) return;
      seen.add(query);
      for (const segment of pipelineOf(query)) {
         const filters = Array.isArray(segment.filterList)
            ? (segment.filterList as unknown[])
            : [];
         const marked = [
            ...new Set(
               filters
                  .map(markedTarget)
                  .filter((t): t is string => t !== undefined),
            ),
         ];
         if (marked.length > 0) {
            out.push({
               targets: marked,
               refinement: filters.filter((f) => !markedTarget(f)),
            });
         }
         for (const qf of queryFieldsOf(segment)) {
            if (qf.type === "turtle") visitQuery(qf);
         }
      }
      const head = structOf(query.structRef, modelDef);
      if (head) visitStruct(head);
   };
   const visitStruct = (struct: Node) => {
      if (seen.has(struct)) return;
      seen.add(struct);
      if (isNode(struct.query)) visitQuery(struct.query);
      for (const field of fieldsOf(struct)) {
         if (field.type === "turtle") visitQuery(field);
         else if (Array.isArray(field.fields)) visitStruct(field);
      }
   };
   if (isNode(root.query) || Array.isArray(root.fields)) visitStruct(root);
   else visitQuery(root);
   return out;
}

/**
 * The first refinement `root` reads whose `where:` names a target's output
 * that is not a plain projection of a same-named source field: the target,
 * when the stage names one of the package's, and what the refinement
 * needs. Every marked stage is read. Fails closed: a stage whose marker
 * names no target of the package, or names more than one, is refused
 * whatever its filters (only a re-root writes a marker), and a target
 * whose shape could not be read admits no refinement `where:`.
 */
function refinementWhereProblem(
   root: Node,
   modelDef: Pick<ModelDef, "contents">,
   targets: readonly ExtractQueryTarget[],
): { target?: ExtractQueryTarget; marked: string; needs: string } | undefined {
   for (const stage of markedStagesOf(root, modelDef)) {
      const [marked] = stage.targets;
      const target =
         stage.targets.length === 1
            ? targets.find((t) => t.declaredBy.target.toLowerCase() === marked)
            : undefined;
      if (!target) {
         return {
            marked,
            needs:
               stage.targets.length > 1
                  ? `a stage is marked as the re-root of more than one extract (${stage.targets.join(", ")}), which no re-root writes`
                  : `a stage is marked as the re-root of ${marked}, which is not one of this package's extract targets: only a re-root writes that marker`,
         };
      }
      const subject =
         target.kind === "view"
            ? `${target.declaredBy.sourceName} -> ${target.declaredBy.viewName}`
            : (target.declaredBy.queryName ?? "");
      // malloy-text: a message naming the author's own target, never compiled
      const later = `filter in a later stage (${subject} -> { where: … }) instead`;
      const whereable = target.shape?.whereable;
      for (const filter of stage.refinement) {
         const e = isNode(filter) ? filter.e : undefined;
         for (const path of fieldPathsIn(e)) {
            const name = path.join(".");
            if (path.length === 1 && whereable?.has(path[0])) continue;
            const output = target.shape?.outputs.includes(path[0]);
            return {
               target,
               marked,
               needs: !whereable
                  ? `its where: on ${name} cannot be checked against ${subject}'s outputs, which could not be read; ${later}`
                  : path.length !== 1 || !output
                    ? `its where: names ${name}, which ${subject} does not output as a plain projection of a source field of that name; ${later}`
                    : `its where: names ${name}, which ${subject} outputs as something other than ${target.shape!.head}'s ${name} (a measure, its own definition, or another value under that name), so it would filter the stored output where live filters ${target.shape!.head}'s rows; ${later}`,
            };
         }
      }
   }
   return undefined;
}

/**
 * Refuse a query that reads a refinement of an extract target whose
 * `where:` names an output that is not a plain projection of a same-named
 * source field, however the refinement was reached (a call, an alias, a
 * source built on one). Nothing for a query that reads none.
 */
export function assertRefinementWhere(
   query: unknown,
   modelDef: Pick<ModelDef, "contents"> | undefined,
   targets: readonly ExtractQueryTarget[],
): void {
   if (!isNode(query) || !modelDef || targets.length === 0) return;
   const problem = refinementWhereProblem(query, modelDef, targets);
   if (problem) {
      throw new ExtractRefinementRefusedError(
         problem.target
            ? problem.needs
            : `A query may not run a refinement the package's extracts cannot answer: ${problem.needs}`,
         problem.target?.declaredBy,
      );
   }
}

/**
 * Each `timezone:` `query` sets anywhere it reads: on any stage, a nested
 * one included, on its head source, or on a query-shaped source or join it
 * reads through, however deep (Malloy does not lift an inner stage's zone
 * onto the source built on it). Fails closed: a zone anywhere on the read
 * counts.
 */
function zonesSet(query: Node, modelDef: Pick<ModelDef, "contents">): string[] {
   const zones: string[] = [];
   const seen = new Set<unknown>();
   const zoneOf = (n: Node) => {
      if (typeof n.queryTimezone === "string") zones.push(n.queryTimezone);
   };
   const inQuery = (q: Node) => {
      if (seen.has(q)) return;
      seen.add(q);
      for (const s of pipelineOf(q)) {
         zoneOf(s);
         for (const f of queryFieldsOf(s)) {
            if (f.type === "turtle") inQuery(f);
         }
      }
      const head = structOf(q.structRef, modelDef);
      if (head) inStruct(head);
   };
   const inStruct = (struct: Node) => {
      if (seen.has(struct)) return;
      seen.add(struct);
      zoneOf(struct);
      if (isNode(struct.query)) inQuery(struct.query);
      for (const f of fieldsOf(struct)) {
         if (Array.isArray(f.fields)) inStruct(f);
      }
   };
   inQuery(query);
   return zones;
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
   const zones = zonesSet(query, modelDef);
   if (zones.length === 0) return;
   // A copy built in the zone the query sets answers as live: every
   // truncation it holds was computed there.
   const otherZone = targets.filter((t) => {
      const built = t.shape?.buildZone;
      return !built || !zones.every((z) => sameZone(z, built.zone));
   });
   const hit = queryRead(query, modelDef, otherZone, new Set<string>());
   if (hit) {
      throw new ExtractTimezoneRefusedError(hit.target.declaredBy, hit.field);
   }
}

/**
 * Each model-level definition of `models` (a query or a source) that
 * reads a refinement of an extract target its copy cannot answer, as the
 * load fails on it (`extract-refined`, docs/extracts.md, "Model-level
 * uses"): `<file>:<line>: [extract-refined] <message>`, 1-based, once per
 * definition however many models import it. `relative` names a compiled
 * location's file as the package does; a definition outside the package
 * is not this package's to report.
 */
export function extractRefinedLines(
   models: Iterable<Pick<ModelDef, "contents"> | undefined>,
   targets: readonly ExtractQueryTarget[],
   relative: (url: string) => string | undefined,
): string[] {
   if (targets.length === 0) return [];
   const lines: string[] = [];
   const seen = new Set<string>();
   for (const modelDef of models) {
      if (!modelDef) continue;
      for (const [name, def] of Object.entries(
         modelDef.contents as Record<string, unknown>,
      )) {
         if (!isNode(def)) continue;
         if (def.type !== "query" && !Array.isArray(def.fields)) continue;
         const at = isNode(def.location) ? def.location : undefined;
         const url = typeof at?.url === "string" ? at.url : undefined;
         const file = url ? relative(url) : undefined;
         if (!file) continue;
         const range = isNode(at?.range) ? at.range : undefined;
         const start = isNode(range?.start) ? range.start : undefined;
         const line = typeof start?.line === "number" ? start.line : 0;
         const key = `${file}\u0000${line}\u0000${name}`;
         if (seen.has(key)) continue;
         seen.add(key);
         const problem = refinementWhereProblem(def, modelDef, targets);
         if (!problem) continue;
         lines.push(
            `${file}:${line + 1}: [extract-refined] ${name} refines ${problem.target?.declaredBy.target ?? problem.marked}, an extract's target, and does not compile against its stored copy: ${problem.needs}`,
         );
      }
   }
   return lines;
}
