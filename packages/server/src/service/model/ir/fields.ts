// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A compiled struct's fields and the names they go by: the accessors every
 * walk over a compiled source shares, rather than each restating them.
 */

/** A compiled field, as far as its name goes. */
export interface NamedField {
   name?: unknown;
   as?: unknown;
}

/** The name a compiled field goes by on its source: its `as`, else its `name`. */
export function activeName(f: NamedField): string {
   return String(f.as ?? f.name);
}

/**
 * {@link activeName}, or undefined when the field (or the name it goes by)
 * is not a string.
 */
export function fieldNameOf(field: unknown): string | undefined {
   const f = field as NamedField | null | undefined;
   const name = f?.as ?? f?.name;
   return typeof name === "string" ? name : undefined;
}

/**
 * The struct types a real join (and a source) has, as against a record or
 * array column.
 */
export const JOIN_TYPES: ReadonlySet<string> = new Set([
   "composite",
   "table",
   "sql_select",
   "query_source",
   "virtual",
]);

/** Whether compiled field `f` is a real join, not a record or array column. */
export function isRealJoin(f: { join?: unknown; type?: unknown }): boolean {
   return (
      f.join !== undefined &&
      typeof f.type === "string" &&
      JOIN_TYPES.has(f.type)
   );
}

/** Whether a compiled expression type is an aggregate (a measure). */
export function isAggregateExpression(t: unknown): boolean {
   return t === "aggregate" || t === "ungrouped_aggregate";
}

/** A compiled struct's fields, none when it holds no list of them. */
export function fieldsOf<F = NamedField>(struct: unknown): F[] {
   const fields = (struct as { fields?: unknown } | null | undefined)?.fields;
   return Array.isArray(fields) ? (fields as F[]) : [];
}

/**
 * A compiled struct's fields, by the name each goes by. `strict`: a `fields`
 * that is there but not a list is malformed IR, and throws, for a walk that
 * fails closed on it; otherwise it reads as no fields.
 */
export function fieldsByName<F extends NamedField = NamedField>(
   struct: unknown,
   strict = false,
): Map<string, F> {
   const out = new Map<string, F>();
   const fields = (struct as { fields?: unknown } | null | undefined)?.fields;
   if (strict && fields != null && !Array.isArray(fields)) {
      throw new TypeError("a compiled struct's fields are not a list");
   }
   for (const f of fieldsOf<F>(struct)) out.set(activeName(f), f);
   return out;
}

/** The names a compiled struct's fields go by, string ones only. */
export function fieldNames(struct: unknown): string[] {
   return fieldsOf(struct).flatMap((f) => fieldNameOf(f) ?? []);
}

/**
 * The field `path` names on `source`, through the joins on the way, or
 * undefined (for an empty path too); `strict` as for {@link fieldsByName}.
 */
export function fieldAt<F extends NamedField = NamedField>(
   source: unknown,
   path: readonly string[],
   strict = false,
): F | undefined {
   let at: unknown = source;
   let field: F | undefined;
   for (const name of path) {
      field = fieldsByName<F>(at, strict).get(name);
      if (field === undefined) return undefined;
      at = field;
   }
   return field;
}
