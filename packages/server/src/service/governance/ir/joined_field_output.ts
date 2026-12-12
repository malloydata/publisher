// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which joined fields a compiled query returns as its own output columns
 * without the notes live gives them, read from the query's IR. A table that
 * answers a join from stored columns exposes the join as a record of them,
 * and Malloy's grammar has no way to annotate a record literal's field.
 * Live's column inherits the joined field's notes (`#(doc)`,
 * `#(classification)`, a render tag such as `# currency`), so a served
 * column without them is not live's.
 *
 * {@link carryJoinedFieldAnnotations} closes that gap in the compiled
 * model: it gives each record field the annotations of the joined field it
 * stands for, so a query compiled afterwards returns the column with live's
 * notes. A column that still comes back without them is reported here, and
 * its query is answered live: a view compiled into the model before the
 * notes were carried, or a record the carry could not match to live's join.
 * Every other query on the table is not affected.
 *
 * Shared by every served shape that replaces a join with a record of stored
 * columns: an inlined join_one (#1665), an inlined join_many's pair table
 * (#1658) and a rollup's path grain (#2048). Malloy exports no type for the
 * IR, so every node is duck-typed here, once.
 *
 * Only a column that IS the joined field carries its notes: `group_by:
 * j.field`, `select: j.field`, in any stage or nest, or in a view the query
 * reads by name. A field that reads it under another name (`x is j.field`,
 * a dimension `d is j.field`) carries no notes live either, and a filter or
 * an aggregate returns no column of the field.
 */

/** A joined field returned as an output column. */
export interface JoinedFieldOutput {
   /** `[join, field]`. */
   path: string[];
}

interface QueryField {
   type?: unknown;
   path?: unknown;
   pipeline?: unknown;
   name?: unknown;
   as?: unknown;
   annotations?: { inherits?: unknown };
}

const MAX_DEPTH = 64;

/**
 * The first output column of a compiled query that is one of `annotated`'s
 * joined fields and inherits no notes (`annotated` maps a join's name to its annotated fields,
 * each named from below the join: `f`, or `k.f` for a field of a record
 * nested in the join's),
 * with `unreadable` set when a part of the pipeline cannot be read, so a
 * caller fails closed. `pipeline` is the prepared query's `_query.pipeline`
 * (governance/ir/prepared_query.ts reads it); `sourceFields` the queried
 * source's fields, through which a view read by name (`nest: v`) resolves.
 */
export function annotatedJoinedOutput(
   pipeline: unknown,
   sourceFields: unknown,
   annotated: ReadonlyMap<string, ReadonlySet<string>>,
): { output?: JoinedFieldOutput; unreadable: boolean } {
   const views = new Map<string, QueryField>();
   for (const f of Array.isArray(sourceFields)
      ? (sourceFields as QueryField[])
      : []) {
      const name = typeof f.as === "string" ? f.as : f.name;
      if (f.type === "turtle" && typeof name === "string") views.set(name, f);
   }
   let unreadable = false;
   const visiting = new Set<string>();
   const walk = (
      segments: unknown,
      depth: number,
   ): JoinedFieldOutput | void => {
      if (depth > MAX_DEPTH || !Array.isArray(segments)) {
         unreadable = true;
         return;
      }
      for (const segment of segments as { queryFields?: unknown }[]) {
         const fields = segment?.queryFields;
         if (fields === undefined) continue;
         if (!Array.isArray(fields)) {
            unreadable = true;
            continue;
         }
         for (const qf of fields as QueryField[]) {
            if (qf?.type === "turtle") {
               const found = walk(qf.pipeline, depth + 1);
               if (found) return found;
               continue;
            }
            if (qf?.type !== "fieldref") continue;
            const p = qf.path;
            if (
               !Array.isArray(p) ||
               p.some((name) => typeof name !== "string")
            ) {
               unreadable = true;
               continue;
            }
            const path = p as string[];
            // `j.f`, or `j.k.f` through a record nested in `j`'s (a path of
            // join_manys stored as one pair table), named from below `j`.
            // A column that inherits notes was compiled against a record
            // field the carry annotated (nothing else annotates one), so it
            // carries live's.
            if (
               path.length >= 2 &&
               annotated.get(path[0])?.has(path.slice(1).join(".")) &&
               qf.annotations?.inherits === undefined
            ) {
               return { path };
            }
            // A view read by name: its own columns are the query's.
            const view = path.length === 1 ? views.get(path[0]) : undefined;
            if (view && !visiting.has(path[0])) {
               visiting.add(path[0]);
               const found = walk(view.pipeline, depth + 1);
               visiting.delete(path[0]);
               if (found) return found;
            }
         }
      }
   };
   const output = walk(pipeline, 0);
   return { ...(output ? { output } : {}), unreadable };
}

interface StructField {
   name?: unknown;
   as?: unknown;
   type?: unknown;
   join?: unknown;
   fields?: unknown;
   annotations?: unknown;
}

/** A record column, or an array of values or records. */
function isRecord(f: StructField): boolean {
   return f.type === "record" || f.type === "array";
}

/** A join to another source (Malloy marks a record `join: "one"` too). */
function isJoin(f: StructField): boolean {
   return f.join !== undefined && Array.isArray(f.fields) && !isRecord(f);
}

function fieldsByName(node: unknown): Map<string, StructField> {
   const fields = (node as { fields?: unknown } | undefined)?.fields;
   const out = new Map<string, StructField>();
   if (!Array.isArray(fields)) return out;
   for (const f of fields as StructField[]) {
      const name = typeof f?.as === "string" ? f.as : f?.name;
      if (typeof name === "string") out.set(name, f);
   }
   return out;
}

/**
 * Give each field of a record in `served` that stands for a joined field of
 * `live` that field's annotations, so a query compiled against `served`
 * afterwards returns the column with live's notes. `served` is a compiled
 * source over a stored table, `live` the author's compiled source it
 * answers for. A record stands for a join when `served` declares it under
 * the name `live` declares a join by; a record inside it stands for the
 * join one hop further (a pair table's path), and a join on both sides is
 * walked into. Returns how many fields it annotated.
 *
 * Mutates `served` in place, so call it before any query compiles against
 * it: Malloy reads the notes off the field's definition when it compiles a
 * query that returns the field (`annotations.inherits` on the column). The
 * notes are live's own object, so the column's notes are live's, source
 * locations included.
 */
export function carryJoinedFieldAnnotations(
   served: unknown,
   live: unknown,
): number {
   let carried = 0;
   const walk = (
      s: unknown,
      l: unknown,
      inRecord: boolean,
      depth: number,
   ): void => {
      if (depth > MAX_DEPTH) return;
      const liveFields = fieldsByName(l);
      for (const [name, sf] of fieldsByName(s)) {
         const lf = liveFields.get(name);
         if (!lf) continue;
         if (Array.isArray(sf.fields)) {
            // A record standing for a join, or a join on both sides. Malloy
            // marks a record `join: "one"` too, so a join is told by type.
            if (isJoin(lf) && (isJoin(sf) || isRecord(sf))) {
               walk(sf, lf, inRecord || isRecord(sf), depth + 1);
            }
            continue;
         }
         if (
            inRecord &&
            !Array.isArray(lf.fields) &&
            lf.annotations !== undefined &&
            sf.annotations === undefined
         ) {
            sf.annotations = lf.annotations;
            carried++;
         }
      }
   };
   walk(served, live, false, 0);
   return carried;
}

/**
 * {@link carryJoinedFieldAnnotations} for every source a compiled model
 * over stored tables (`served`) declares under a name the author's
 * compiled model (`live`) declares too. Returns how many fields it
 * annotated.
 */
export function carryJoinedAnnotationsByName(
   served: unknown,
   live: unknown,
): number {
   const contentsOf = (m: unknown) =>
      ((m as { contents?: unknown } | undefined)?.contents ?? {}) as Record<
         string,
         unknown
      >;
   const liveContents = contentsOf(live);
   let carried = 0;
   for (const [name, def] of Object.entries(contentsOf(served))) {
      if (Object.hasOwn(liveContents, name)) {
         carried += carryJoinedFieldAnnotations(def, liveContents[name]);
      }
   }
   return carried;
}
