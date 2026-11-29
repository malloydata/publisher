// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { modelDefToModelInfo, type ModelDef } from "@malloydata/malloy";
import type * as Malloy from "@malloydata/malloy-interfaces";
import { ModelCompilationError } from "../errors";

type Givens = NonNullable<ModelDef["givens"]>;

/**
 * `modelDefToModelInfo` compiles every named and anonymous query to SQL just to
 * read its output schema, binding no givens, so a query that bakes a default-less
 * given throws. The SQL is discarded, so a placeholder default yields the same
 * schema; the retry runs on a copy and the caller's `modelDef` is never touched.
 */
export function modelInfoOf(modelDef: ModelDef): Malloy.ModelInfo {
   try {
      return modelDefToModelInfo(modelDef);
   } catch (err) {
      // Malloy compiles a computed parameter default but cannot describe
      // one, and throws a bare error that would answer 500: a compile error
      // naming the parameter instead.
      const computed =
         (err as Error)?.message === "Invalid parameter default value"
            ? computedParameterDefault(modelDef)
            : undefined;
      if (computed) {
         throw new ModelCompilationError({
            message:
               `Parameter '${computed.parameter}' of source '${computed.source}' ` +
               `has a computed default, not a literal one; a parameter's ` +
               `default must be a literal value (a string, number, boolean, ` +
               `date, timestamp or filter literal), so write the value itself.`,
         });
      }
      if (!isUnboundGiven(err) || !modelDef.givens) throw err;
      try {
         return modelDefToModelInfo({
            ...modelDef,
            givens: withPlaceholderDefaults(modelDef.givens),
         });
      } catch {
         throw err;
      }
   }
}

function isUnboundGiven(err: unknown): boolean {
   return (err as { code?: unknown })?.code === "compiler-given-no-value";
}

function withPlaceholderDefaults(givens: Givens): Givens {
   const out: Givens = {};
   for (const [id, given] of Object.entries(givens)) {
      if (given.default !== undefined) {
         out[id] = given;
         continue;
      }
      // A filter given's SQL emit needs a filter literal, not a null.
      const isFilter = given.type.type === "filter expression";
      out[id] = {
         ...given,
         default: isFilter
            ? { node: "filterLiteral", filterSrc: "" }
            : { node: "null" },
      };
   }
   return out;
}

/** The default kinds Malloy describes a parameter by (its `to_stable`). */
const LITERAL_DEFAULTS = new Set([
   "numberLiteral",
   "stringLiteral",
   "filterLiteral",
   "dateLiteral",
   "timestampLiteral",
   "timestamptzLiteral",
   "true",
   "false",
   "null",
]);

/**
 * The first parameter, among the model's sources, whose default is computed
 * (`concat('a', 'b')`, `$GIVEN`) rather than a literal: Malloy compiles it,
 * but cannot describe it, and describing the model would throw a bare error
 * that answers 500. Undefined when every default is a literal.
 */
function computedParameterDefault(
   modelDef: ModelDef,
): { source: string; parameter: string } | undefined {
   for (const [source, def] of Object.entries(modelDef.contents ?? {})) {
      const params = (def as { parameters?: Record<string, unknown> })
         .parameters;
      for (const [parameter, raw] of Object.entries(params ?? {})) {
         const value = (raw as { value?: { node?: unknown } | null }).value;
         if (value && !LITERAL_DEFAULTS.has(String(value.node))) {
            return { source, parameter };
         }
      }
   }
   return undefined;
}
