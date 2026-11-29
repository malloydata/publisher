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
