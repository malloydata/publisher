// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a compiled source is rooted on, as a hand-written `#(extract)` reads
 * it (`service/extracts/storage_rewrite.ts`):
 * a query or `.sql()` read (`isQueryShaped`), a table, or anything else; and
 * what the definition a copy is built on holds that a copy of its rows
 * cannot carry.
 *
 * Pure: reads the compiled definitions it is handed.
 */

import {
   expressionIsScalar,
   isSourceDef,
   type ModelDef,
   type SourceDef,
} from "@malloydata/malloy";
import { isRealJoin } from "./fields";
import { isQueryShaped } from "../../materialization/domain/query_shaped";
import { governanceRouteOf } from "../../core/annotations/annotation_reader";

/**
 * What a compiled source is rooted on, through every alias, `extend`,
 * `include` and import: a query (or a `.sql()` read), a table on a
 * connection, or anything else (a composite, a virtual source).
 */
export type SourceRoot =
   | {
        query: true;
        /** What its head's compiled definition holds that a copy of its rows cannot carry. */
        uncarried?: Uncarried[];
     }
   | { connection: string; table: string }
   | { other: true };

/** One thing a head defines that `-> { select: * }` does not carry. */
export interface Uncarried {
   kind:
      | "measures"
      | "views"
      | "joins"
      | "dimensions read through a join"
      | "primary_key"
      | "timezone"
      | "internal fields"
      | "private fields"
      | "classified fields"
      | "access annotations";
   name: string;
}

export const UNCARRIED_ORDER: Uncarried["kind"][] = [
   "measures",
   "views",
   "joins",
   "dimensions read through a join",
   "primary_key",
   "timezone",
   "internal fields",
   "private fields",
   "classified fields",
   "access annotations",
];

/** Whether compiled expression `e` reads a field through one of `joins`. */
function readsThroughJoin(e: unknown, joins: ReadonlySet<string>): boolean {
   if (Array.isArray(e)) return e.some((x) => readsThroughJoin(x, joins));
   if (!e || typeof e !== "object") return false;
   const n = e as { node?: unknown; path?: unknown };
   if (
      n.node === "field" &&
      Array.isArray(n.path) &&
      n.path.length > 1 &&
      joins.has(String(n.path[0]))
   ) {
      return true;
   }
   return Object.values(e).some((x) => readsThroughJoin(x, joins));
}

/** The note texts of a compiled annotation, those it inherits included. */
export function annotationTexts(annotation: unknown): string[] {
   const a = (annotation ?? {}) as {
      notes?: { text?: unknown }[];
      blockNotes?: { text?: unknown }[];
      inherits?: unknown;
   };
   return [
      ...[...(a.blockNotes ?? []), ...(a.notes ?? [])].map((n) =>
         String(n.text ?? ""),
      ),
      ...(a.inherits ? annotationTexts(a.inherits) : []),
   ];
}

/** The access route a note is on, read wide (`governanceRouteOf`), or undefined. */
function accessRouteOf(text: string): string | undefined {
   const route = governanceRouteOf(text);
   return route === "classification" || route === "carries" ? route : undefined;
}

/** Whether `annotation` holds an access-relevant note: `#(classification)` or `#(carries)`, read wide so a near-miss spelling fails closed. */
export function classifies(annotation: unknown): boolean {
   return annotationTexts(annotation).some(
      (t) => accessRouteOf(t) !== undefined,
   );
}

/**
 * What compiled source `head` defines that a copy of its rows
 * (`head -> { select: * }`) cannot carry, in a stable order; empty for a
 * named query or anything that is not a source. A copy holds columns
 * only: no measure, view, join, primary_key, timezone, access modifier,
 * and no field or source annotation an access policy reads.
 */
export function uncarriedOf(head: unknown): Uncarried[] {
   const h = (head ?? {}) as {
      fields?: unknown;
      primaryKey?: unknown;
      queryTimezone?: unknown;
      annotations?: unknown;
   };
   if (!Array.isArray(h.fields)) return [];
   const fields = h.fields as {
      name: string;
      as?: string;
      type?: string;
      join?: unknown;
      e?: unknown;
      expressionType?: Parameters<typeof expressionIsScalar>[0];
      accessModifier?: string;
      annotations?: unknown;
   }[];
   const nameOf = (f: (typeof fields)[number]) => f.as ?? f.name;
   const joins = new Set(fields.filter(isRealJoin).map(nameOf));
   const out: Uncarried[] = [];
   for (const f of fields) {
      const name = nameOf(f);
      if (f.type === "turtle") out.push({ kind: "views", name });
      else if (isRealJoin(f)) out.push({ kind: "joins", name });
      else if (f.expressionType && !expressionIsScalar(f.expressionType)) {
         out.push({ kind: "measures", name });
      } else if (readsThroughJoin(f.e, joins)) {
         out.push({ kind: "dimensions read through a join", name });
      } else if (classifies(f.annotations)) {
         out.push({ kind: "classified fields", name });
      } else if (f.accessModifier === "internal") {
         out.push({ kind: "internal fields", name });
      } else if (f.accessModifier === "private") {
         out.push({ kind: "private fields", name });
      }
   }
   if (typeof h.primaryKey === "string") {
      out.push({ kind: "primary_key", name: h.primaryKey });
   }
   if (typeof h.queryTimezone === "string") {
      out.push({ kind: "timezone", name: h.queryTimezone });
   }
   for (const text of annotationTexts(h.annotations)) {
      const route = accessRouteOf(text);
      if (route) {
         out.push({ kind: "access annotations", name: `#(${route})` });
      }
   }
   return out.sort(
      (a, b) =>
         UNCARRIED_ORDER.indexOf(a.kind) - UNCARRIED_ORDER.indexOf(b.kind),
   );
}

/**
 * A compiled source's root (`SourceRoot`), by the check Malloy's `persist`
 * reads (`isQueryShaped`): Malloy compiles an alias, an `extend` or an
 * `include` of a query or `.sql()` source, here or imported, to one of
 * the same type. `head`, the compiled definition it is built on, decides
 * what a copy of its rows cannot carry: every such thing `head` holds, an
 * `include` that leaves one out included (it names a field the copy does
 * not have), but its primary_key or timezone only while `def` keeps it.
 */
export function sourceRootOf(def: unknown, head?: unknown): SourceRoot {
   const d = (def ?? {}) as {
      type?: unknown;
      connection?: unknown;
      tablePath?: unknown;
   };
   if (isQueryShaped(d)) {
      const own = def as { primaryKey?: unknown; queryTimezone?: unknown };
      const uncarried = (head === undefined ? [] : uncarriedOf(head)).filter(
         (u) =>
            u.kind === "primary_key"
               ? own.primaryKey === u.name
               : u.kind === "timezone"
                 ? own.queryTimezone === u.name
                 : true,
      );
      return uncarried.length ? { query: true, uncarried } : { query: true };
   }
   if (
      d.type === "table" &&
      typeof d.connection === "string" &&
      typeof d.tablePath === "string"
   ) {
      return { connection: d.connection, table: d.tablePath };
   }
   return { other: true };
}

/** The source at `name`, or that a query at `name` runs on, by the name it has. */
export function sourceAt(
   modelDef: ModelDef,
   name: string,
): { name: string; source: SourceDef } | undefined {
   const at = modelDef.contents[name];
   if (at?.type !== "query") {
      return at && isSourceDef(at) ? { name, source: at } : undefined;
   }
   const { structRef } = at;
   // One extended where it is queried goes by the name of what it extends.
   const base = typeof structRef === "string" ? structRef : structRef.as;
   return base === undefined || base === name
      ? undefined
      : sourceAt(modelDef, base);
}
