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
      // A refused version's stand-in (stand_in.ts) reads its stubs as
      // virtual sources, which compiling a query's SQL cannot resolve with
      // no virtual map: the schema is the same read as a table, and the SQL
      // is discarded.
      if (hasVirtualSource(modelDef)) {
         return modelInfoOf(virtualAsTable(modelDef) as ModelDef);
      }
      // Malloy compiles a parameter default it cannot describe (a computed
      // one, or a negated number) and throws a bare error that would answer
      // 500: a compile error naming the parameter instead.
      const [undescribable] =
         (err as Error)?.message === "Invalid parameter default value"
            ? undescribableParameterDefaults(modelDef)
            : [];
      if (undescribable) {
         throw new ModelCompilationError({ message: undescribable.message });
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

/** The code `/compile` reports an {@link UndescribableParameterDefault} under. */
export const PARAMETER_DEFAULT_NOT_LITERAL_CODE =
   "parameter-default-not-literal";

/** A parameter default a model's description cannot express. */
export interface UndescribableParameterDefault {
   source: string;
   parameter: string;
   /** Why, and what to write instead: the compile error's message. */
   message: string;
}

/**
 * Each parameter of an exported source whose default Malloy compiles but
 * cannot describe (`modelDefToModelInfo` throws "Invalid parameter default
 * value" for it, which would answer 500): a computed default
 * (`concat('a', 'b')`, `$GIVEN`, `1 + 1`), or a negated number (`-1`), which
 * Malloy reads as an expression rather than a number literal. Publish refuses
 * each as a compile error (424), and `/compile` reports each as one.
 * Empty when every default is a literal.
 */
export function undescribableParameterDefaults(
   modelDef: ModelDef,
): UndescribableParameterDefault[] {
   const out: UndescribableParameterDefault[] = [];
   const exported = new Set(modelDef.exports ?? []);
   for (const [source, def] of Object.entries(modelDef.contents ?? {})) {
      if (!exported.has(source)) continue;
      const params = (def as { parameters?: Record<string, unknown> })
         .parameters;
      for (const [parameter, raw] of Object.entries(params ?? {})) {
         const value = (raw as { value?: DefaultNode | null }).value;
         if (!value || LITERAL_DEFAULTS.has(String(value.node))) continue;
         const negated = negatedNumber(value);
         const what = `Parameter '${parameter}' of source '${source}'`;
         out.push({
            source,
            parameter,
            message:
               negated !== undefined
                  ? `${what} has the default -${negated}, a negated number, ` +
                    `which Malloy reads as an expression rather than a number ` +
                    `literal, so the model's description cannot express it. ` +
                    `Give the parameter a default of zero or more, or no ` +
                    `default, and pass the negative value where the source is ` +
                    `used.`
                  : `${what} has a computed default, not a literal one; a ` +
                    `parameter's default must be a literal value (a string, ` +
                    `a number of zero or more, a boolean, a date, a timestamp ` +
                    `or a filter literal), so write the value itself.`,
         });
      }
   }
   return out;
}

/** A compiled default's expression node, as far as this file reads it. */
interface DefaultNode {
   node?: unknown;
   e?: DefaultNode;
   literal?: unknown;
}

/** The number a `-<number literal>` default negates, if it is one. */
function negatedNumber(value: DefaultNode): string | undefined {
   return value.node === "unary-" &&
      value.e?.node === "numberLiteral" &&
      typeof value.e.literal === "string"
      ? value.e.literal
      : undefined;
}

/** Whether `value` holds a virtual source anywhere. */
function hasVirtualSource(value: unknown): boolean {
   if (Array.isArray(value)) return value.some(hasVirtualSource);
   if (!value || typeof value !== "object") return false;
   const node = value as Record<string, unknown>;
   if (node.type === "virtual" && typeof node.connection === "string") {
      return true;
   }
   return Object.values(node).some(hasVirtualSource);
}

/** `value` with each virtual source read as a table of its name. */
function virtualAsTable(value: unknown): unknown {
   if (Array.isArray(value)) return value.map(virtualAsTable);
   if (!value || typeof value !== "object") return value;
   const node = value as Record<string, unknown>;
   const out: Record<string, unknown> = {};
   for (const [key, child] of Object.entries(node)) {
      out[key] = virtualAsTable(child);
   }
   if (node.type === "virtual" && typeof node.connection === "string") {
      out.type = "table";
      out.tablePath = String(node.name ?? "");
   }
   return out;
}
