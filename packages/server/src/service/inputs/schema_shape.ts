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

/** The longest native type a contract may name. */
const MAX_RAW_TYPE_LENGTH = 512;

/** SQL words that never appear, unquoted, in a type name. */
const STATEMENT_WORDS = new Set([
   "SELECT",
   "FROM",
   "UNION",
   "INSERT",
   "UPDATE",
   "DELETE",
   "DROP",
   "CREATE",
   "ALTER",
   "INTO",
   "EXEC",
   "EXECUTE",
   "CALL",
   "GRANT",
   "ATTACH",
   "COPY",
   "PRAGMA",
]);

/**
 * Why `raw` is not a native type name, or undefined when it is one. A
 * contract's `rawType` (and a column's `nativeType`) is the host's to keep and
 * reaches the SQL Malloy generates (a cast, an array's element), so it must
 * read as a type name in every dialect: one or more words (`DOUBLE
 * PRECISION`, `TIMESTAMP WITH TIME ZONE`), then bracketed parameters
 * (`DECIMAL(18,2)`, `ARRAY<STRING>`, `STRUCT("a b" INTEGER)`, `INTEGER[]`),
 * balanced, with no comma outside them. Quoting it instead would change what
 * type it names, so one that is not a type name is refused.
 */
export function rawTypeRefusal(raw: unknown): string | undefined {
   if (typeof raw !== "string") return "a raw type is not text";
   if (raw.length === 0 || raw.length > MAX_RAW_TYPE_LENGTH) {
      return "a raw type is empty or too long";
   }
   if (!/^[A-Za-z_"]/.test(raw)) return "a raw type does not start with a word";
   // DuckDB's union column, as Malloy names it: the whole text is that word.
   if (raw.toUpperCase() === "UNION") return undefined;
   const close: Record<string, string> = { "(": ")", "<": ">", "[": "]" };
   const stack: string[] = [];
   let i = 0;
   while (i < raw.length) {
      const c = raw[i];
      if (c === '"') {
         // A quoted name (a member's, or Postgres's `"char"`): anything but
         // a quote, a backslash or a control character, up to its close.
         const end = raw.indexOf('"', i + 1);
         if (end < 0) return "a raw type leaves a quote open";
         // eslint-disable-next-line no-control-regex
         if (/[\\\u0000-\u001f\u007f]/.test(raw.slice(i + 1, end))) {
            return "a raw type quotes a name it may not";
         }
         i = end + 1;
         continue;
      }
      if (/[A-Za-z_]/.test(c)) {
         let j = i;
         while (j < raw.length && /[A-Za-z0-9_]/.test(raw[j])) j++;
         const word = raw.slice(i, j).toUpperCase();
         // DuckDB's `UNION(num INTEGER, str VARCHAR)` is a type: the word
         // followed by its parameters. Anything else it starts is not.
         const unionType = word === "UNION" && /^ *\(/.test(raw.slice(j));
         if (STATEMENT_WORDS.has(word) && !unionType) {
            return "a raw type holds a statement word";
         }
         i = j;
         continue;
      }
      if (/[0-9 ]/.test(c)) {
         i++;
         continue;
      }
      if (c === "(" || c === "<" || c === "[") {
         stack.push(close[c]);
         i++;
         continue;
      }
      if (c === ")" || c === ">" || c === "]") {
         if (stack.pop() !== c) return "a raw type's brackets do not balance";
         i++;
         continue;
      }
      // A qualified name (`myschema.mood`).
      if (c === ".") {
         i++;
         continue;
      }
      if (c === "'") {
         // A parameter's literal (ClickHouse's `DateTime64(3, 'UTC')`):
         // only inside parameters, or as the name after COLLATE (Snowflake,
         // BigQuery), with no quote, backslash or control character in it.
         const end = raw.indexOf("'", i + 1);
         const collation = /\bCOLLATE +$/i.test(raw.slice(0, i));
         if ((stack.length === 0 && !collation) || end < 0) {
            return "a raw type holds a literal outside its parameters";
         }
         // eslint-disable-next-line no-control-regex
         if (/[\\\u0000-\u001f\u007f]/.test(raw.slice(i + 1, end))) {
            return "a raw type holds a literal it may not";
         }
         i = end + 1;
         continue;
      }
      // A hyphen joining two words (Postgres's `USER-DEFINED`).
      if (
         c === "-" &&
         /[A-Za-z0-9_]/.test(raw[i - 1] ?? "") &&
         /[A-Za-z_]/.test(raw[i + 1] ?? "")
      ) {
         i++;
         continue;
      }
      if (c === "," || c === ":" || c === "=" || c === "-") {
         if (stack.length === 0) {
            return "a raw type has punctuation outside its parameters";
         }
         // `--` opens a comment in every dialect.
         if (c === "-" && raw[i + 1] === "-") {
            return "a raw type holds a comment";
         }
         i++;
         continue;
      }
      return "a raw type holds a character a type name does not";
   }
   if (stack.length > 0) return "a raw type's brackets do not balance";
   return undefined;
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
   if (t.rawType !== undefined) {
      const why = rawTypeRefusal(t.rawType);
      if (why) return `an element type: ${why}`;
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
   if (field.rawType !== undefined) {
      const why = rawTypeRefusal(field.rawType);
      if (why) return `a field: ${why}`;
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

/**
 * Takes out of `field` (a column, a member or an element type, changed in
 * place) each type text that does not read as a type name: Malloy then has the
 * column as one it cannot name, and the text, which would reach the SQL it
 * makes, is returned instead.
 */
export function takeUnnamedTypes(field: unknown): string[] {
   if (!isRecord(field)) return [];
   const taken: string[] = [];
   if (
      field.rawType !== undefined &&
      rawTypeRefusal(field.rawType) !== undefined
   ) {
      taken.push(String(field.rawType));
      delete field.rawType;
   }
   taken.push(...takeUnnamedTypes(field.elementTypeDef));
   if (Array.isArray(field.fields)) {
      taken.push(...field.fields.flatMap(takeUnnamedTypes));
   }
   return taken;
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
