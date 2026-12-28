// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The string fields of a source, which a probe of how it compares them selects. */

import { malloyIdentifiers } from "../../core/query_text";

/** How many joins deep a source's string fields are read; past it, unknown. */
export const MAX_JOIN_DEPTH = 4;

/** Most string fields read for one source; past it, the rest are unknown. */
const MAX_FIELDS_PER_SOURCE = 2000;

/** One string field of a source: its path and whether it can be selected alone. */
export interface StringLeaf {
   path: string[];
   selectable: boolean;
}

/**
 * Every string field of `struct` and of its joins, to {@link MAX_JOIN_DEPTH}
 * joins deep, by path. A field Malloy cannot select alone (an aggregate or
 * an analytic one), or whose name Malloy would not read back as one
 * identifier, is listed unselectable.
 */
export function stringLeaves(struct: unknown): StringLeaf[] {
   const out: StringLeaf[] = [];
   const walk = (fields: unknown, prefix: string[], depth: number) => {
      if (!Array.isArray(fields)) return;
      for (const f of fields as Record<string, unknown>[]) {
         if (out.length >= MAX_FIELDS_PER_SOURCE) return;
         const name = String(f.as ?? f.name ?? "");
         if (name === "") continue;
         if (typeof f.join === "string" && Array.isArray(f.fields)) {
            if (depth < MAX_JOIN_DEPTH)
               walk(f.fields, [...prefix, name], depth + 1);
            continue;
         }
         if (f.type !== "string") continue;
         const path = [...prefix, name];
         const kind = f.expressionType;
         out.push({
            path,
            selectable:
               (kind === undefined || kind === "scalar") &&
               path.every((p) => malloyIdentifiers(p).length === 1),
         });
      }
   };
   walk((struct as { fields?: unknown } | undefined)?.fields, [], 0);
   return out;
}
