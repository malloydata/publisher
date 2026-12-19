// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The conformance fixture's comparison of result metadata: a served answer's
 * fields against live's, name, kind, type and annotations, with the two
 * differences every stored read has on main tolerated when asked
 * ({@link TOLERANCES}). Read by conformance.component.spec.ts and the extract
 * variant (extract_conformance.component.spec.ts).
 */

import type {
   Answer,
   WireField,
} from "../../../../src/test_helpers/conformance/package_runner";
import { withoutDrillExpression } from "./drill_expression";

/**
 * Metadata differences every stored read has on main, tolerated per case so
 * each case still says whether its rows, tier and remaining metadata match,
 * and gated once each by the spec that tolerates them.
 */
export const TOLERANCES = {
   "number-subtype": {
      reason:
         "a number read from a stored table loses its integer/decimal subtype",
   },
   "drill-metadata": {
      reason:
         "the #(malloy) drill_expression differs from live's for a column read from a stored table (its code is the stored column, or the definition, not live's); every other #(malloy) key is compared",
   },
} as const;
export type Tolerance = keyof typeof TOLERANCES;

/**
 * A result type with the tolerated differences set aside, a nest's fields
 * included: every number's subtype, and the `drill_expression` of every
 * `#(malloy)` annotation.
 */
function tolerantType(
   type: unknown,
   tolerate: readonly Tolerance[],
   depth = 0,
): unknown {
   if (depth > 32 || type === null || typeof type !== "object") return type;
   if (Array.isArray(type)) {
      return type.map((a) =>
         tolerate.includes("drill-metadata") &&
         typeof (a as { value?: unknown })?.value === "string"
            ? {
                 ...(a as object),
                 value: withoutDrillExpression((a as { value: string }).value),
              }
            : tolerantType(a, tolerate, depth + 1),
      );
   }
   return Object.fromEntries(
      Object.entries(type as Record<string, unknown>)
         .filter(
            ([k]) => !(k === "subtype" && tolerate.includes("number-subtype")),
         )
         .map(([k, v]) => [k, tolerantType(v, tolerate, depth + 1)]),
   );
}

/**
 * The first difference in result metadata, or undefined. With tolerances,
 * a number's subtype and each `#(malloy)` annotation's `drill_expression`
 * are not compared.
 */
export function fieldDifference(
   live: Answer,
   served: Answer,
   tolerate: readonly Tolerance[] = [],
): string | undefined {
   const a = live.fields;
   const b = served.fields;
   if (a.length !== b.length) {
      return `fields ${a.map((f) => f.name).join(",")} against ${b.map((f) => f.name).join(",")}`;
   }
   const type = (f: WireField) => tolerantType(f.type, tolerate);
   const notes = (f: WireField) =>
      tolerate.includes("drill-metadata")
         ? f.annotations.map(withoutDrillExpression)
         : f.annotations;
   for (let i = 0; i < a.length; i++) {
      const pairs: [string, unknown, unknown][] = [
         ["name", a[i].name, b[i].name],
         ["kind", a[i].kind, b[i].kind],
         ["type", type(a[i]), type(b[i])],
         ["annotations", notes(a[i]), notes(b[i])],
      ];
      for (const [key, x, y] of pairs) {
         if (JSON.stringify(x) !== JSON.stringify(y)) {
            return `${a[i].name}.${key}: ${JSON.stringify(x)} against ${JSON.stringify(y)}`;
         }
      }
   }
   return undefined;
}

/** The tolerances a served answer needs to match live's metadata. */
export function tolerancesNeeded(live: Answer, served: Answer): Tolerance[] {
   const subsets: Tolerance[][] = [
      [],
      ["number-subtype"],
      ["drill-metadata"],
      ["number-subtype", "drill-metadata"],
   ];
   // The smallest that matches; all of them when none does, so a failure
   // names the difference no tolerance covers.
   return (
      subsets.find((s) => fieldDifference(live, served, s) === undefined) ??
      subsets[subsets.length - 1]
   );
}
