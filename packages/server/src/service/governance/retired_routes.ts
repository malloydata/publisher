// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { routeOfNote } from "../core/annotations/annotation_reader";

/**
 * Retired annotation routes, watched so a leftover marker fails load rather
 * than fails open (backs `gate_classification.ts`'s
 * `assertNoRetiredRouteMarkers`). Malloy's bracket routing is generic, so a
 * leftover `#(partition)` would otherwise parse, load clean and serve every
 * row.
 */
export const RETIRED_ROUTES = ["partition"] as const;

/**
 * Whether any of `texts` routes (by Malloy's own routing, never a text
 * match) to one of `RETIRED_ROUTES` — same convention as
 * `authorize.ts`'s `containsAuthorizeAnnotationTag`. Returns the matched
 * route name, or `undefined`.
 */
export function containsRetiredRouteTag(texts: string[]): string | undefined {
   for (const text of texts) {
      const route = routeOfNote(text);
      if (
         route !== undefined &&
         (RETIRED_ROUTES as readonly string[]).includes(route)
      ) {
         return route;
      }
   }
   return undefined;
}

/** Depth cap for {@link reachesRetiredRouteTagBelow}, matching the other IR walks. */
export const MAX_RETIRED_ROUTE_WALK_DEPTH = 200;

/**
 * Whether a retired-route marker (see {@link RETIRED_ROUTES}) sits ANYWHERE
 * inside `struct`'s own IR below the struct level — on a field, a nested
 * pipeline, an inline `compose(...)`, or any other node a targeted resolver
 * does not visit. A marker one level too low is not a no-op: the source
 * would publish clean and serve every row.
 *
 * Joins are descended into: no retired marker is legitimate anywhere.
 *
 * Throws past the depth cap rather than returning `undefined` — an unread
 * chain is "unknown", and every caller treats a throw as "assume a marker is
 * there".
 */
export function reachesRetiredRouteTagBelow(
   node: unknown,
   seen: WeakSet<object> = new WeakSet(),
   depth = 0,
): string | undefined {
   if (depth > MAX_RETIRED_ROUTE_WALK_DEPTH) {
      throw new Error("retired-route IR walk exceeded max depth");
   }
   if (node === null || typeof node !== "object") return undefined;
   if (seen.has(node as object)) return undefined;
   seen.add(node as object);

   if (Array.isArray(node)) {
      for (const item of node) {
         const found = reachesRetiredRouteTagBelow(item, seen, depth + 1);
         if (found) return found;
      }
      return undefined;
   }

   const record = node as Record<string, unknown>;

   if (depth > 0) {
      for (const key of ["blockNotes", "notes"]) {
         const arr = record[key];
         if (!Array.isArray(arr)) continue;
         const texts = arr
            .map((n) =>
               typeof n === "string"
                  ? n
                  : n &&
                      typeof n === "object" &&
                      typeof (n as { text?: unknown }).text === "string"
                    ? (n as { text: string }).text
                    : undefined,
            )
            .filter((text): text is string => text !== undefined);
         const found = containsRetiredRouteTag(texts);
         if (found) return found;
      }
   }

   for (const [key, value] of Object.entries(record)) {
      // The root's OWN `annotations` (and the `inherits` chain under it) is
      // exactly what a caller checking own-level notes reads separately, so
      // skipping it is what makes this "below the struct level". Deeper
      // `annotations` are field/view notes, which is the case being hunted.
      if (depth === 0 && key === "annotations") continue;
      const found = reachesRetiredRouteTagBelow(value, seen, depth + 1);
      if (found) return found;
   }
   return undefined;
}
