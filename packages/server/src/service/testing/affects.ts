// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a failing test affects, from Malloy's own references (a reviewer's
 * ask on the design: "a not_null failure on a dimension matters to every
 * measure, view and named query that uses that dimension; Malloy knows that
 * lineage and dbt does not").
 *
 * Read from the compiled model, never by parsing text: a field's expression
 * names the fields it reads (`{ node: "field", path }`, and Malloy's
 * `refSummary.fieldUsage`), so the fields of a source that read a failing
 * field, transitively, then the views of that source and the named queries
 * over it that read any of them, are what a failure affects. Experimental:
 * the design reserves `affects` until Malloy exposes lineage itself; this
 * reads what the IR already carries, and an empty list means "none found",
 * not "none".
 */

import type { ModelDef } from "@malloydata/malloy";

type Json = unknown;

/** Every field path an IR fragment reads, as `a.b`. */
function referencedPaths(node: Json, out: Set<string>, depth = 0): void {
   if (depth > 60 || node === null || typeof node !== "object") return;
   if (Array.isArray(node)) {
      for (const item of node) referencedPaths(item, out, depth + 1);
      return;
   }
   const obj = node as Record<string, Json>;
   if (obj.node === "field" && Array.isArray(obj.path)) {
      out.add((obj.path as string[]).join("."));
   }
   if (Array.isArray(obj.fieldUsage)) {
      for (const u of obj.fieldUsage as { path?: string[] }[]) {
         if (Array.isArray(u?.path)) out.add(u.path.join("."));
      }
   }
   if (obj.type === "fieldref" && Array.isArray(obj.path)) {
      out.add((obj.path as string[]).join("."));
   }
   for (const [key, value] of Object.entries(obj)) {
      // A nested source's own fields are not this fragment's references.
      if (key === "fields" || key === "structRef" || key === "structSource") {
         continue;
      }
      referencedPaths(value, out, depth + 1);
   }
}

interface FieldLike {
   name: string;
   as?: string;
   type: string;
   pipeline?: Json;
   /** `private` or `internal`: off the published surface. */
   accessModifier?: string;
}

function nameOf(f: FieldLike): string {
   return f.as ?? f.name;
}

function sourceOf(query: Record<string, Json>): string | undefined {
   const ref = query.structRef;
   if (typeof ref === "string") return ref;
   if (ref && typeof ref === "object") {
      const r = ref as Record<string, Json>;
      return (r.as as string) ?? (r.name as string);
   }
   return undefined;
}

/**
 * A function from a test's subject (`orders.order_total`, or `orders`) to
 * what a failure on it affects: `orders.revenue`, `orders.by_region (view)`,
 * `revenue_by_region (query)`. Only what the package publishes is named: a
 * `private:` or `internal:` field or view, or a query the model does not
 * export, is followed (a published field that reads it is affected) but
 * never listed, since a result is read by whoever may read test results.
 */
export function affectsReader(
   modelDef: ModelDef,
): (subject: string) => string[] {
   const contents = (modelDef.contents ?? {}) as unknown as Record<
      string,
      Record<string, Json>
   >;
   const cache = new Map<string, string[]>();
   const exported = new Set(modelDef.exports ?? []);
   return (subject: string) => {
      const hit = cache.get(subject);
      if (hit) return hit;
      const dot = subject.indexOf(".");
      const sourceName = dot < 0 ? subject : subject.slice(0, dot);
      const fieldName = dot < 0 ? undefined : subject.slice(dot + 1);
      const source = contents[sourceName];
      if (!source || !Array.isArray(source.fields)) {
         cache.set(subject, []);
         return [];
      }
      const fields = source.fields as FieldLike[];
      // Each field's references, once.
      const reads = new Map<string, Set<string>>();
      for (const f of fields) {
         const refs = new Set<string>();
         referencedPaths({ ...f, name: undefined, as: undefined }, refs);
         reads.set(nameOf(f), refs);
      }
      // The failing set: the field itself, or, for a source test, every field.
      const failing = new Set<string>(
         fieldName ? [fieldName] : fields.map(nameOf),
      );
      const affectedFields = new Set<string>();
      let grew = true;
      while (grew) {
         grew = false;
         for (const f of fields) {
            const name = nameOf(f);
            if (failing.has(name) || affectedFields.has(name)) continue;
            const refs = reads.get(name) ?? new Set();
            if (
               [...refs].some(
                  (r) =>
                     failing.has(r) ||
                     affectedFields.has(r) ||
                     failing.has(r.split(".")[0]),
               )
            ) {
               affectedFields.add(name);
               if (f.type !== "turtle") failing.add(name);
               grew = true;
            }
         }
      }
      const out: string[] = [];
      for (const f of fields) {
         const name = nameOf(f);
         if (!affectedFields.has(name) || f.accessModifier !== undefined)
            continue;
         out.push(
            f.type === "turtle"
               ? `${sourceName}.${name} (view)`
               : `${sourceName}.${name}`,
         );
      }
      if (!fieldName) {
         // A source test affects every view of the source.
         for (const f of fields) {
            if (
               f.type === "turtle" &&
               f.accessModifier === undefined &&
               !affectedFields.has(nameOf(f))
            ) {
               out.push(`${sourceName}.${nameOf(f)} (view)`);
            }
         }
      }
      // Named queries over the source that read an affected field.
      for (const [name, entry] of Object.entries(contents)) {
         if (entry?.type !== "query" || !exported.has(name)) continue;
         if (sourceOf(entry) !== sourceName) continue;
         const refs = new Set<string>();
         referencedPaths(entry.pipeline, refs);
         const touches =
            !fieldName ||
            [...refs].some(
               (r) =>
                  failing.has(r) ||
                  affectedFields.has(r) ||
                  failing.has(r.split(".")[0]),
            );
         if (touches) out.push(`${name} (query)`);
      }
      cache.set(subject, out);
      return out;
   };
}
