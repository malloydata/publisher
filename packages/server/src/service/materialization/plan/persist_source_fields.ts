// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Leaf readers of one compiled persist source: its output columns, its
 * `#@ persist` annotation fields, and the shape of its entry-point gate
 * classification. They live apart from build_plan.ts so the modules build_plan
 * composes (incremental_declaration, materialization_eligibility) can read a
 * source without importing build_plan back.
 */

import { exploreOf } from "../../governance/ir/compiled_model";
import { errorCodeOf } from "../../../error_code";
import type { AtomicField, PersistSource } from "@malloydata/malloy";
import {
   destinationOf,
   persistAnnotationFields,
   placementOf,
   readRouteIfAny,
} from "./declaration";
import { components } from "../../../api";
import { logger } from "../../../logger";

type WireColumn = components["schemas"]["Column"];

/** Output columns of a persist source, degrading to [] if unavailable. */
export function deriveColumns(persistSource: PersistSource): WireColumn[] {
   try {
      return exploreOf(persistSource)
         .intrinsicFields.filter((f) => f.isAtomicField())
         .map((f) => ({
            name: f.name,
            type: String((f as AtomicField).type),
         }));
   } catch (err) {
      logger.warn("Failed to derive columns for persist source", {
         sourceID: persistSource.sourceID,
         code: errorCodeOf(err),
      });
      return [];
   }
}

/**
 * All scalar key=value fields of a source's `#@ persist` annotation, with
 * `storage=` and `name=` read by the placement rule; {} if absent or
 * unparseable. The control plane uses `name` as the table name (it may carry
 * a container path like `dataset.table`). The full set is returned so new
 * directives flow through without a publisher change.
 */
export function deriveAnnotationFields(
   persistSource: PersistSource,
): Record<string, string> {
   return persistAnnotationFields(persistSource.annotations);
}

/**
 * The `storage=` destination a persist source declares, trimmed; undefined
 * for none, and for one that names nothing (refused at eligibility).
 */
export function declaredStorage(
   persistSource: PersistSource,
): string | undefined {
   const tag = readRouteIfAny(persistSource.annotations, "@");
   return tag ? destinationOf(tag, "persist") : undefined;
}

/** Whether a persist source's `storage=` names nothing, which refuses it. */
export function declaresEmptyStorage(persistSource: PersistSource): boolean {
   const tag = readRouteIfAny(persistSource.annotations, "@");
   return tag !== undefined && "refused" in placementOf(tag, "persist");
}

/**
 * Names of a compiled source's declared parameters with no bound value
 * (`value` null). Fail-closed: a parameter is unbound unless demonstrably
 * bound, and an unexpected shape throws (the caller refuses). A missing
 * `parameters` field is normal, so a renamed field is the one drift this
 * misses; the real-compiler eligibility spec pins that shape.
 */
export function unboundParameterNamesOf(def: unknown): string[] {
   if (def === null || typeof def !== "object") {
      throw new Error("compiled source definition is not readable");
   }
   const parameters = (def as { parameters?: unknown }).parameters;
   if (parameters === undefined || parameters === null) return [];
   if (typeof parameters !== "object" || Array.isArray(parameters)) {
      throw new Error(
         `compiled source 'parameters' has an unexpected shape (${
            Array.isArray(parameters) ? "array" : typeof parameters
         })`,
      );
   }
   const unbound: string[] = [];
   for (const [name, param] of Object.entries(
      parameters as Record<string, unknown>,
   )) {
      const bound =
         param !== null &&
         typeof param === "object" &&
         (param as { value?: unknown }).value !== null &&
         (param as { value?: unknown }).value !== undefined;
      if (!bound) unbound.push(name);
   }
   return unbound;
}

/** Max IR depth {@link unboundParametersReadOf} walks: a hang backstop. */
const MAX_PARAMETER_WALK_DEPTH = 200;

/**
 * The names a `{ node: "parameter" }` reference anywhere in `tree` reads,
 * skipping `skip`'s keys at the top level only. Throws past the depth limit.
 */
function parameterReferences(
   tree: unknown,
   skip: ReadonlySet<string>,
): Set<string> {
   const names = new Set<string>();
   const seen = new WeakSet<object>();
   const walk = (node: unknown, depth: number, top: boolean): void => {
      if (node === null || typeof node !== "object") return;
      if (seen.has(node)) return;
      if (depth > MAX_PARAMETER_WALK_DEPTH) {
         throw new Error("the source is nested too deeply to read");
      }
      seen.add(node);
      const n = node as { node?: unknown; path?: unknown };
      if (n.node === "parameter" && Array.isArray(n.path)) {
         const [name] = n.path as unknown[];
         if (typeof name === "string") names.add(name);
      }
      for (const [key, value] of Object.entries(node)) {
         if (top && skip.has(key)) continue;
         walk(value, depth + 1, false);
      }
   };
   walk(tree, 0, true);
   return names;
}

/**
 * The unbound parameters of a compiled source ({@link unboundParameterNamesOf})
 * that it reads: one a reference anywhere in its definition reads (a `where:`,
 * a field, a join, a query stage), or one it forwards as an argument
 * (`s2(y::number) is s(x is y)`) to a parameter it reads. A parameter it
 * reads in no way leaves it one relation, which can be stored: Malloy keys a
 * query-shaped source with one the same way. Fail-closed: a reference to a
 * parameter that is neither its own nor an argument it passes (one forwarded
 * through more than one level, whose path the definition does not keep)
 * reads every unbound parameter, and an unreadable definition throws (the
 * caller refuses).
 */
export function unboundParametersReadOf(def: unknown): string[] {
   const unbound = unboundParameterNamesOf(def);
   if (unbound.length === 0) return [];
   const d = def as { arguments?: unknown; parameters?: unknown };
   const args =
      d.arguments !== null && typeof d.arguments === "object"
         ? (d.arguments as Record<string, unknown>)
         : {};
   const read = parameterReferences(def, new Set(["parameters", "arguments"]));
   const own = new Set(Object.keys((d.parameters ?? {}) as object));
   const passed = new Set(Object.keys(args));
   if ([...read].some((name) => !own.has(name) && !passed.has(name))) {
      return unbound;
   }
   return unbound.filter(
      (p) =>
         read.has(p) ||
         Object.entries(args).some(
            ([name, arg]) =>
               read.has(name) && parameterReferences(arg, new Set()).has(p),
         ),
   );
}
