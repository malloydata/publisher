// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Leaf readers of one compiled persist source: its output columns, its
 * `#@ persist` annotation fields, and the shape of its entry-point gate
 * classification. They live apart from build_plan.ts so the modules build_plan
 * composes (incremental_declaration, materialization_eligibility) can read a
 * source without importing build_plan back.
 */

import type { SourceMap } from "../text/source_map";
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
import { reportPlanDiagnostic } from "./plan_diagnostics";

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
      reportPlanDiagnostic(
         "warn",
         "persist_columns_underived",
         "Failed to derive columns for persist source",
         {
            sourceID: persistSource.sourceID,
            code: errorCodeOf(err),
         },
      );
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

/**
 * Why a source with unbound parameters `unbound` is not stored, on every
 * mechanism: a source with an unbound parameter is never stored, read or
 * not; one whose parameters are all bound (`s(x is 1)`) is an ordinary
 * source.
 */
export function unboundParameterReason(
   sourceName: string,
   unbound: readonly string[],
): string {
   const list = unbound.map((p) => `'${p}'`).join(", ");
   const bound = unbound.map((p) => `${p} is …`).join(", ");
   return (
      `it declares unbound parameter(s) ${list}; a source with an unbound ` +
      `parameter is not stored. Bind it (\`${sourceName}(${bound})\`) to store it`
   );
}

/** Max IR depth {@link readsBoundArgument} walks: a hang backstop. */
const MAX_ARGUMENT_WALK_DEPTH = 200;

/**
 * Whether a compiled source extends a bound invocation of a source that
 * reads the parameter it binds (`source: e is s(x is 50) extend { … }`, `s`
 * reading `x` in a `where:` or a field): its definition carries the call's
 * `arguments` and a `{ node: "parameter" }` reference to one of them outside
 * them. Malloy cannot key such a source's build as a stored relation. A
 * query source over the invocation (`s(x is 50) -> { … }`) carries the call
 * inside its query, not at its top level, and is not one; nor is an
 * extension of a call whose source reads no parameter. A joined source is
 * never looked into: a reference there belongs to the joined call, not the
 * outer one. Fail closed: a definition too deep to read is one.
 */
export function readsBoundArgument(def: unknown): boolean {
   if (def === null || typeof def !== "object") return false;
   const args = (def as { arguments?: unknown }).arguments;
   if (
      args === null ||
      typeof args !== "object" ||
      Object.keys(args as object).length === 0
   ) {
      return false;
   }
   const bound = new Set(Object.keys(args as object));
   const seen = new WeakSet<object>();
   const reads = (node: unknown, depth: number, top: boolean): boolean => {
      if (node === null || typeof node !== "object" || seen.has(node)) {
         return false;
      }
      if (depth > MAX_ARGUMENT_WALK_DEPTH) return true;
      seen.add(node);
      const n = node as { node?: unknown; path?: unknown; join?: unknown };
      // A join field (`join: "one"`): never an array, whose `join` is a method.
      if (!top && typeof n.join === "string") return false;
      if (n.node === "parameter") {
         const [name] = Array.isArray(n.path) ? (n.path as unknown[]) : [];
         return typeof name === "string" && bound.has(name);
      }
      return Object.entries(node).some(
         ([key, value]) =>
            !(top && (key === "arguments" || key === "parameters")) &&
            reads(value, depth + 1, false),
      );
   };
   return reads(def, 0, true);
}

/**
 * Why a source {@link readsBoundArgument} is not stored, on every mechanism,
 * with what stores it instead.
 */
export function boundInvocationReason(sourceName: string): string {
   return (
      `it extends a bound invocation of a source that reads the parameter ` +
      `it binds, which cannot be keyed as a stored relation, so it is not ` +
      `stored. Write it as a query source over the invocation ` +
      `(\`source: ${sourceName} is s(x is …) -> { select: * } extend { … }\`), ` +
      `which is stored, or persist that query shape with #@ persist`
   );
}

/**
 * The first source in `sourceID`'s extend chain, itself first, that
 * {@link readsBoundArgument}: a source extending one inherits a build that
 * cannot be keyed. The walk stops at a query hop, whose output is a relation
 * of its own (`s(x is 50) -> { … } extend { … }` is stored). Undefined when
 * none does.
 */
export function unkeyableInChain(
   map: SourceMap,
   sourceID: string,
): string | undefined {
   let node = map.node(sourceID);
   for (let hops = 0; node && hops < 64; hops++) {
      if (readsBoundArgument(node.def)) return node.sourceID;
      const base = node.base;
      if (!base || base.hop === "query" || base.sourceID === undefined) {
         return undefined;
      }
      node = map.node(base.sourceID);
   }
   return undefined;
}
