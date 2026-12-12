// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A rollup's `freshness` group, read strictly: `freshness.window=`,
 * `freshness.max=` and `freshness.fallback=` as on `#@ persist` and
 * `#(materialize)`, where a key
 * outside the group or a value the publisher cannot read is a malformed
 * declaration, which fails the publish and the load (the load-vs-refused
 * policy). Read by `#(rollup)`.
 *
 * Pure.
 */

import {
   FRESHNESS_KEYS,
   freshnessKeyProblem,
   maxShorterThanWindow,
   freshnessWindowSeconds,
   type DeclaredFreshness,
   type FreshnessFallback,
} from "../domain/freshness";
import type { RouteTag } from "./declaration";
import { routeGroup } from "../../annotation_reader";

/** What a `freshness` group declares, or why it cannot be read. */
type FreshnessGroupRead =
   | { freshness?: DeclaredFreshness }
   | { unknownKeys: string[] }
   | { invalid: string };

/**
 * The `freshness` group at `path` (`["freshness"]`): nothing when it is
 * not written; its unknown keys; or why a value is unusable (a window that is
 * not a whole number greater than zero and one unit of `s`, `m`, `h`, `d`,
 * `w`, a max that is not one or is shorter than the window, a fallback
 * outside `live`, `refuse` (the retired `stale_ok` still reads), or a
 * group written as a plain value).
 */
export function readFreshnessGroup(
   tag: RouteTag,
   path: readonly string[],
): FreshnessGroupRead {
   const written = [...(routeGroup(tag, ...path)?.entries() ?? [])].map(
      ([k]) => k,
   );
   // Each key by its full path: a deleted key is not one, and a key written
   // into a deleted group is (writesPath in annotation_reader.ts).
   const keys = written.filter((key) => tag.has(...path, key));
   if (keys.length === 0) {
      if (!tag.has(...path) || written.length > 0) return {};
      return {
         invalid:
            '`freshness` takes properties, as freshness.window="24h" or freshness.fallback="live"',
      };
   }
   const unknownKeys = keys.filter((k) => !FRESHNESS_KEYS.has(k));
   if (unknownKeys.length > 0) return { unknownKeys };
   const freshness: DeclaredFreshness = {};
   for (const key of ["window", "fallback", "max"] as const) {
      if (!keys.includes(key)) continue;
      const value = tag.text(...path, key);
      const invalid = freshnessKeyProblem(key, value);
      if (invalid !== undefined) return { invalid };
      if (key === "window") freshness.window = value!.trim();
      else if (key === "max") freshness.max = value!.trim();
      else freshness.fallback = value as FreshnessFallback;
   }
   const shorter = maxShorterThanWindow(freshness.window, freshness.max);
   if (shorter !== undefined) return { invalid: shorter };
   return { freshness };
}

/**
 * One rollup's freshness from the declarations of its measures at one grain
 * and placement, or the field two of them disagree on (windows compare as
 * durations, so `24h` and `1d` agree). A declaration that says nothing about
 * a field leaves it to the others.
 */
export function mergeRollupFreshness(
   declared: readonly (DeclaredFreshness | undefined)[],
):
   | { freshness?: DeclaredFreshness }
   | { conflict: "window" | "fallback" | "max" } {
   const merged: DeclaredFreshness = {};
   for (const d of declared) {
      if (!d) continue;
      if (d.window !== undefined) {
         if (
            merged.window !== undefined &&
            freshnessWindowSeconds(merged.window) !==
               freshnessWindowSeconds(d.window)
         ) {
            return { conflict: "window" };
         }
         merged.window = d.window;
      }
      if (d.fallback !== undefined) {
         if (merged.fallback !== undefined && merged.fallback !== d.fallback) {
            return { conflict: "fallback" };
         }
         merged.fallback = d.fallback;
      }
      if (d.max !== undefined) {
         if (
            merged.max !== undefined &&
            freshnessWindowSeconds(merged.max) !== freshnessWindowSeconds(d.max)
         ) {
            return { conflict: "max" };
         }
         merged.max = d.max;
      }
   }
   return Object.keys(merged).length > 0 ? { freshness: merged } : {};
}

/**
 * A rollup's source layer: `own`, field by field over `base`, its base's own
 * source-level declaration. Undefined when neither declares anything.
 */
export function rollupSourceFreshness(
   own: DeclaredFreshness | undefined,
   base: DeclaredFreshness | undefined,
): DeclaredFreshness | undefined {
   const window = own?.window ?? base?.window;
   const fallback = own?.fallback ?? base?.fallback;
   // The bound is the rollup's own declaration's, else its base's: a
   // rollup goes stale and expires with its base unless it says otherwise.
   const max = own?.max ?? base?.max;
   if (window === undefined && fallback === undefined && max === undefined) {
      return undefined;
   }
   return {
      ...(window !== undefined ? { window } : {}),
      ...(fallback !== undefined ? { fallback } : {}),
      ...(max !== undefined ? { max } : {}),
   };
}
