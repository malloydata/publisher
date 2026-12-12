// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a schema stored in a version's contract may hold (docs/inputs.md,
 * §2): exactly what a connection answers a table or `.sql()` schema with.
 * A contract is kept outside the server (a host stores it), so every key is
 * allowlisted: the def's own keys, and fields that are columns (atomic, a
 * record, an array), recursing into a record's fields and an array's
 * members. Nothing that carries SQL is allowed but an `.sql()` def's
 * `selectStr`, which its users compare with the SQL the compile asks for:
 * no join, no filter, no expression but Malloy's own `each` member of an
 * array (`each is value`).
 *
 * Pure.
 */

/** A def's keys, by kind. */
const DEF_KEYS: Record<"table" | "sql_select", ReadonlySet<string>> = {
   table: new Set([
      "type",
      "name",
      "dialect",
      "tablePath",
      "connection",
      "fields",
   ]),
   sql_select: new Set([
      "type",
      "name",
      "dialect",
      "connection",
      "selectStr",
      "fields",
   ]),
};

/** A column field's keys. */
const FIELD_KEYS = new Set([
   "name",
   "type",
   "numberType",
   "rawType",
   "fields",
   "join",
   "elementTypeDef",
   "e",
]);

/** An array's element type's keys. */
const ELEMENT_KEYS = new Set([
   "type",
   "numberType",
   "rawType",
   "elementTypeDef",
]);

/** The atomic column types. */
const ATOMIC = new Set([
   "string",
   "number",
   "boolean",
   "date",
   "timestamp",
   "timestamptz",
   "json",
   "sql native",
]);

const NUMBER_KINDS = new Set(["integer", "float", "bigint"]);

function isRecord(value: unknown): value is Record<string, unknown> {
   return value !== null && typeof value === "object" && !Array.isArray(value);
}

/** The one expression a column may carry: an array's `each` member, `value`. */
function isEachOfValue(e: unknown): boolean {
   return (
      isRecord(e) &&
      Object.keys(e).length === 2 &&
      e.node === "field" &&
      Array.isArray(e.path) &&
      e.path.length === 1 &&
      e.path[0] === "value"
   );
}

/** Why an array's element type is not a column's, or undefined. */
function elementRefusal(t: unknown, depth: number): string | undefined {
   if (depth > 32 || !isRecord(t)) return "an element type is not one";
   for (const key of Object.keys(t)) {
      if (!ELEMENT_KEYS.has(key))
         return "an element type carries a key that is not allowed";
   }
   if (t.type === "record_element") return undefined;
   if (t.type === "array") return elementRefusal(t.elementTypeDef, depth + 1);
   if (typeof t.type !== "string" || !ATOMIC.has(t.type)) {
      return "an element type is not a column type";
   }
   if (
      t.numberType !== undefined &&
      !(typeof t.numberType === "string" && NUMBER_KINDS.has(t.numberType))
   ) {
      return "an element type has an unknown number kind";
   }
   if (t.rawType !== undefined && typeof t.rawType !== "string") {
      return "an element type has a raw type that is not text";
   }
   return undefined;
}

/** Why `field` is not a column, or undefined. `inArray`: a member of an array. */
function fieldRefusal(
   field: unknown,
   inArray: boolean,
   depth: number,
): string | undefined {
   if (depth > 32 || !isRecord(field)) return "a field is not one";
   for (const key of Object.keys(field)) {
      if (!FIELD_KEYS.has(key))
         return "a field carries a key that is not allowed";
   }
   if (typeof field.name !== "string") return "a field has no name";
   if (field.e !== undefined) {
      if (!(inArray && field.name === "each" && isEachOfValue(field.e))) {
         return "a field carries an expression";
      }
   }
   if (field.rawType !== undefined && typeof field.rawType !== "string") {
      return "a field has a raw type that is not text";
   }
   if (
      field.numberType !== undefined &&
      !(
         typeof field.numberType === "string" &&
         NUMBER_KINDS.has(field.numberType)
      )
   ) {
      return "a field has an unknown number kind";
   }
   const children = (fields: unknown, ofArray: boolean) => {
      if (!Array.isArray(fields)) return "a field's members are not a list";
      for (const f of fields) {
         const why = fieldRefusal(f, ofArray, depth + 1);
         if (why) return why;
      }
      return undefined;
   };
   switch (field.type) {
      case "record":
         if (field.join !== "one") return "a record is not joined one";
         if (field.elementTypeDef !== undefined) {
            return "a record carries an element type";
         }
         return children(field.fields, false);
      case "array":
         if (field.join !== "many") return "an array is not joined many";
         return (
            elementRefusal(field.elementTypeDef, depth + 1) ??
            children(field.fields, true)
         );
      default:
         if (typeof field.type !== "string" || !ATOMIC.has(field.type)) {
            return "a field is not a column type";
         }
         if (
            field.join !== undefined ||
            field.fields !== undefined ||
            field.elementTypeDef !== undefined
         ) {
            return "a column carries members";
         }
         return undefined;
   }
}

/**
 * Why `schema` is not a stored `kind` def (a table's, or an `.sql()`
 * source's), or undefined when it is one.
 */
export function schemaRefusal(
   schema: unknown,
   kind: "table" | "sql_select",
): string | undefined {
   if (!isRecord(schema)) return "it is not a schema";
   const allowed = DEF_KEYS[kind];
   for (const key of Object.keys(schema)) {
      if (!allowed.has(key)) return "it carries a key that is not allowed";
   }
   if (schema.type !== kind) return `it is not a ${kind} schema`;
   for (const key of ["name", "dialect", "connection"]) {
      if (typeof schema[key] !== "string") return `its ${key} is not text`;
   }
   if (!Array.isArray(schema.fields)) return "its fields are not a list";
   for (const field of schema.fields) {
      const why = fieldRefusal(field, false, 0);
      if (why) return why;
   }
   return undefined;
}

/** Why `fields` are not a declared type's columns, or undefined. */
export function declaredFieldsRefusal(fields: unknown): string | undefined {
   if (!Array.isArray(fields)) return "its fields are not a list";
   for (const field of fields) {
      const why = fieldRefusal(field, false, 0);
      if (why) return why;
   }
   return undefined;
}

/** `field` with only the keys a column keeps, recursively (a capture's). */
export function columnShape(field: unknown): unknown {
   if (!isRecord(field)) return field;
   const out: Record<string, unknown> = {};
   for (const key of FIELD_KEYS) {
      if (field[key] === undefined) continue;
      if (key === "fields" && Array.isArray(field.fields)) {
         out.fields = field.fields.map(columnShape);
      } else if (key === "e") {
         // Only Malloy's own `each is value` survives a capture.
         if (isEachOfValue(field.e)) out.e = field.e;
      } else {
         out[key] = field[key];
      }
   }
   return out;
}

/** `schema` with only the keys a stored `kind` def keeps (a capture's). */
export function defShape(
   schema: unknown,
   kind: "table" | "sql_select",
): unknown {
   if (!isRecord(schema)) return schema;
   const out: Record<string, unknown> = {};
   for (const key of DEF_KEYS[kind]) {
      if (schema[key] === undefined) continue;
      out[key] =
         key === "fields" && Array.isArray(schema.fields)
            ? schema.fields.map(columnShape)
            : schema[key];
   }
   return out;
}
