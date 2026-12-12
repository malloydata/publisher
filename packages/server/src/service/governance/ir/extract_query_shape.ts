// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a compiled query's IR says of each of its output columns, for an
 * extract's describe (`service/extracts/`): the Malloy text it was written
 * as, whether it is a plain projection of one table or SQL column, and, for
 * an aggregate, which function it is and the column it aggregates.
 *
 * The origin's describe gives every column's type, but not the scale of an
 * aggregate: Postgres types `sum(numeric(12,2))` as a bare `numeric`. The
 * column an aggregate reads is what fixes it, and only the IR says which
 * column that is. A column is followed through the source's dimensions that
 * are plain references (`dimension: amt is amount`), renames, joins, measures
 * that reference one another, and earlier stages of the pipeline; anything
 * else (arithmetic, a function, a `pick`, a query source) is left without an
 * origin, which the describe reads as unknown and reports.
 *
 * Pure: it reads what it is handed and duck-types every slot.
 */

import { preparedQueryView, resolveStructRef } from "./prepared_query";

/** A column of a table or of a SQL source, as the origin can describe it. */
export type ExtractColumnRef =
   | {
        readonly kind: "table";
        readonly tablePath: string;
        readonly column: string;
     }
   | { readonly kind: "sql"; readonly sql: string; readonly column: string };

/** One output column of an extract query, as its IR describes it. */
export interface ExtractDescribeColumn {
   /** The output column's name. */
   readonly name: string;
   /** The Malloy text the column was written as (`amount.sum()`), when recorded. */
   readonly code?: string;
   /** The table or SQL column the output is a plain projection of. */
   readonly projection?: ExtractColumnRef;
   /** The aggregate the output computes, when it is one aggregate of one column. */
   readonly aggregate?: {
      /** The compiler's aggregate: `sum`, `min`, `max`, `avg`, `count`, `distinct`. */
      readonly fn: string;
      /** The column aggregated, when it is a plain column. */
      readonly operand?: ExtractColumnRef;
   };
   /**
    * The window calculation (a `calculate:` output) the output is: the window
    * functions it calls (`lead`), and whether it is more than one call of
    * one (`round(lead(x), 2)`, `lead(x) - lag(x)`).
    */
   readonly calculation?: {
      readonly functions: readonly string[];
      readonly wrapped?: true;
   };
}

interface IrNode {
   node?: unknown;
   function?: unknown;
   path?: unknown;
   e?: unknown;
   kids?: { e?: unknown } | unknown;
}

interface IrField {
   type?: unknown;
   expressionType?: unknown;
   name?: unknown;
   as?: unknown;
   e?: unknown;
   code?: unknown;
   path?: unknown;
   join?: unknown;
   fields?: unknown;
   tablePath?: unknown;
   selectStr?: unknown;
}

/** The most references followed for one column before it reads as unknown. */
const MAX_HOPS = 64;

function fieldName(f: IrField): string | undefined {
   if (typeof f.as === "string" && f.as !== "") return f.as;
   return typeof f.name === "string" ? f.name : undefined;
}

function stringPath(p: unknown): string[] | undefined {
   if (!Array.isArray(p) || p.length === 0) return undefined;
   return p.every((s): s is string => typeof s === "string") ? p : undefined;
}

function fieldsOf(struct: IrField | undefined): IrField[] {
   const fs = struct?.fields;
   return Array.isArray(fs)
      ? fs.filter((f): f is IrField => !!f && typeof f === "object")
      : [];
}

/** A column of `struct` read as a table or SQL column, when it is one. */
function originOf(
   struct: IrField,
   column: string,
): ExtractColumnRef | undefined {
   if (struct.type === "table" && typeof struct.tablePath === "string") {
      return { kind: "table", tablePath: struct.tablePath, column };
   }
   if (struct.type === "sql_select" && typeof struct.selectStr === "string") {
      return { kind: "sql", sql: struct.selectStr, column };
   }
   return undefined;
}

/** An expression with a filter taken off (`x.sum() { where: … }`). */
function unfiltered(e: unknown): IrNode | undefined {
   let n = e as IrNode | undefined;
   for (let i = 0; i < MAX_HOPS && n && typeof n === "object"; i++) {
      if (n.node !== "filteredExpr") return n;
      n = (n.kids as { e?: unknown } | undefined)?.e as IrNode | undefined;
   }
   return undefined;
}

/**
 * Whether `field` is an array or record column of its own source (a list or
 * struct the table holds), which the IR keeps as a joined struct with no
 * expression: a column, not a join.
 */
function isNestedColumn(field: IrField): boolean {
   return (
      (field.type === "array" || field.type === "record") &&
      field.e === undefined
   );
}

/**
 * The column `path` names in `struct`, followed through joins and through
 * fields that are plain references to another field.
 */
function columnAt(
   struct: IrField,
   path: readonly string[],
   hops: number,
): ExtractColumnRef | undefined {
   if (hops > MAX_HOPS || path.length === 0) return undefined;
   const [head, ...rest] = path;
   const field = fieldsOf(struct).find((f) => fieldName(f) === head);
   if (!field) return undefined;
   if (rest.length > 0) {
      return field.join !== undefined
         ? columnAt(field, rest, hops + 1)
         : undefined;
   }
   if (isNestedColumn(field)) {
      return typeof field.name === "string"
         ? originOf(struct, field.name)
         : undefined;
   }
   if (field.join !== undefined || Array.isArray(field.fields))
      return undefined;
   if (field.e === undefined) {
      return typeof field.name === "string"
         ? originOf(struct, field.name)
         : undefined;
   }
   const e = unfiltered(field.e);
   const ref = e?.node === "field" ? stringPath(e.path) : undefined;
   return ref ? columnAt(struct, ref, hops + 1) : undefined;
}

/** What an expression over `struct` is: a projection, one aggregate, or neither. */
function shapeOfExpression(
   struct: IrField,
   e: unknown,
   hops: number,
): Pick<ExtractDescribeColumn, "projection" | "aggregate"> {
   if (hops > MAX_HOPS) return {};
   const n = unfiltered(e);
   if (!n) return {};
   if (n.node === "field") {
      const ref = stringPath(n.path);
      return ref ? shapeOfPath(struct, ref, hops + 1) : {};
   }
   if (n.node === "aggregate" && typeof n.function === "string") {
      const operand = unfiltered(n.e);
      const ref =
         operand?.node === "field" ? stringPath(operand.path) : undefined;
      const column = ref ? columnAt(struct, ref, hops + 1) : undefined;
      return {
         aggregate: { fn: n.function, ...(column ? { operand: column } : {}) },
      };
   }
   return {};
}

/** What the field at `path` of `struct` is, followed through references. */
function shapeOfPath(
   struct: IrField,
   path: readonly string[],
   hops: number,
): Pick<ExtractDescribeColumn, "projection" | "aggregate"> {
   if (hops > MAX_HOPS) return {};
   const [head, ...rest] = path;
   const field = fieldsOf(struct).find((f) => fieldName(f) === head);
   if (!field) return {};
   if (rest.length > 0) {
      return field.join !== undefined ? shapeOfPath(field, rest, hops + 1) : {};
   }
   if (isNestedColumn(field)) {
      const column =
         typeof field.name === "string"
            ? originOf(struct, field.name)
            : undefined;
      return column ? { projection: column } : {};
   }
   if (field.join !== undefined || Array.isArray(field.fields)) return {};
   if (field.e === undefined) {
      const column =
         typeof field.name === "string"
            ? originOf(struct, field.name)
            : undefined;
      return column ? { projection: column } : {};
   }
   return shapeOfExpression(struct, field.e, hops + 1);
}

/** The Malloy text a source field was written as, through joins. */
function codeAt(struct: IrField, path: readonly string[]): string | undefined {
   let s: IrField | undefined = struct;
   for (let i = 0; i < path.length && s; i++) {
      const f: IrField | undefined = fieldsOf(s).find(
         (x) => fieldName(x) === path[i],
      );
      if (i === path.length - 1) {
         return typeof f?.code === "string" ? f.code : undefined;
      }
      s = f?.join !== undefined ? f : undefined;
   }
   return undefined;
}

/** Whether `e` is a call of a window function (`lead`, `rank`). */
function isWindowCall(e: {
   node?: unknown;
   name?: unknown;
   overload?: unknown;
}): e is { node: "function_call"; name: string } {
   const returnType = (
      e.overload as { returnType?: { expressionType?: unknown } } | undefined
   )?.returnType;
   return (
      e.node === "function_call" &&
      typeof e.name === "string" &&
      typeof returnType?.expressionType === "string" &&
      returnType.expressionType.endsWith("_analytic")
   );
}

/** The window functions `e` calls, each once, outermost first. */
function windowCallsIn(e: unknown, found: string[] = [], hops = 0): string[] {
   if (!e || typeof e !== "object" || hops > MAX_HOPS) return found;
   const n = e as { node?: unknown; name?: unknown; kids?: unknown };
   const kids = Object.values(n.kids ?? {});
   if (isWindowCall(n) && !found.includes(n.name)) found.push(n.name);
   for (const kid of kids) {
      for (const k of Array.isArray(kid) ? kid : [kid]) {
         windowCallsIn(k, found, hops + 1);
      }
   }
   return found;
}

/**
 * A `calculate:` output's window calculation: the window functions it calls,
 * and whether it is more than one call of one (`round(lead(x), 2)`).
 */
function calculationOf(
   field: IrField,
): ExtractDescribeColumn["calculation"] | undefined {
   if (
      typeof field.expressionType !== "string" ||
      !field.expressionType.endsWith("_analytic")
   ) {
      return undefined;
   }
   const functions = windowCallsIn(field.e);
   const alone =
      functions.length === 1 &&
      isWindowCall((field.e ?? {}) as { node?: unknown });
   return { functions, ...(alone ? {} : { wrapped: true as const }) };
}

interface Stage {
   queryFields?: unknown;
}

/** The output name of a query field: its own name, else its path's last segment. */
function queryFieldName(f: IrField): string | undefined {
   if (f.type === "fieldref") {
      const p = stringPath(f.path);
      return p ? p[p.length - 1] : undefined;
   }
   return fieldName(f);
}

function stageFields(stage: Stage | undefined): IrField[] {
   const fs = stage?.queryFields;
   return Array.isArray(fs)
      ? fs.filter((f): f is IrField => !!f && typeof f === "object")
      : [];
}

/**
 * The shape of output `name` of stage `index` of `stages`, over `source`:
 * stage 0 reads the source, a later stage reads the stage before it, where a
 * plain reference keeps the earlier stage's shape and anything else has none.
 */
function stageColumn(
   source: IrField,
   stages: readonly Stage[],
   index: number,
   name: string,
   hops: number,
): ExtractDescribeColumn {
   const field = stageFields(stages[index]).find(
      (f) => queryFieldName(f) === name,
   );
   if (!field || hops > MAX_HOPS) return { name };
   const ownCode = typeof field.code === "string" ? field.code : undefined;
   const calculation = calculationOf(field);
   if (calculation) {
      return {
         name,
         ...(ownCode !== undefined ? { code: ownCode } : {}),
         calculation,
      };
   }
   if (index === 0) {
      if (field.type === "fieldref") {
         const path = stringPath(field.path) ?? [];
         const code = codeAt(source, path) ?? path.join(".");
         return { name, code, ...shapeOfPath(source, path, hops + 1) };
      }
      return {
         name,
         ...(ownCode !== undefined ? { code: ownCode } : {}),
         ...shapeOfExpression(source, field.e, hops + 1),
      };
   }
   const ref =
      field.type === "fieldref"
         ? stringPath(field.path)
         : unfiltered(field.e)?.node === "field"
           ? stringPath(unfiltered(field.e)?.path)
           : undefined;
   if (!ref || ref.length !== 1) {
      return { name, ...(ownCode !== undefined ? { code: ownCode } : {}) };
   }
   const earlier = stageColumn(source, stages, index - 1, ref[0], hops + 1);
   return {
      ...earlier,
      name,
      ...(ownCode !== undefined ? { code: ownCode } : {}),
   };
}

/**
 * Each output column of the last stage of `prepared` (what a query's
 * `getPreparedQuery()` resolved to), by name, as {@link ExtractDescribeColumn}
 * describes it; empty when its IR has no pipeline this reads (a query over a
 * query source), so every column is then unknown.
 */
export function extractColumnShapes(
   prepared: unknown,
): ExtractDescribeColumn[] {
   const view = preparedQueryView(prepared);
   const source = resolveStructRef(view.structRef, view.modelDef) as
      | IrField
      | undefined;
   const stages = (
      Array.isArray(view.pipeline) ? view.pipeline : []
   ) as Stage[];
   if (!source || stages.length === 0) return [];
   const last = stages.length - 1;
   return stageFields(stages[last])
      .map(queryFieldName)
      .filter((n): n is string => n !== undefined)
      .map((name) => stageColumn(source, stages, last, name, 0));
}

/**
 * The names of a prepared query's nested results: each output field a
 * `nest:` (or a view used as one) produces, as Malloy's result shape records
 * it (a repeated record the query made, `resultMetadata.fieldKind`
 * `struct`). A record or array column the query only selects is not one.
 */
export function extractNestedOutputs(prepared: unknown): string[] {
   const explore = (
      prepared as {
         getPreparedResult?: () => { resultExplore?: { allFields?: unknown } };
      }
   ).getPreparedResult?.().resultExplore;
   const fields = Array.isArray(explore?.allFields) ? explore.allFields : [];
   return fields.flatMap((f) => {
      const field = f as {
         name?: unknown;
         _structDef?: {
            type?: unknown;
            resultMetadata?: { fieldKind?: unknown };
         };
      };
      const def = field._structDef;
      return def?.type === "array" &&
         def.resultMetadata?.fieldKind === "struct" &&
         typeof field.name === "string"
         ? [field.name]
         : [];
   });
}
