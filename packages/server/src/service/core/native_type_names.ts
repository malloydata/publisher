// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The native SQL type names a Malloy cast (`x::'decimal(38,9)'`) may use.
 *
 * Malloy writes the name into the SQL as it stands, and asks the dialect's
 * `validateTypeName` first. Its own check looks at the characters only. This
 * module holds the name to one type as well, on every dialect Malloy
 * registers, so a name that is refused is Malloy's own compile error at the
 * cast, and no SQL is made from it.
 *
 * Malloy does not ask in a source's arguments, which it reads with no
 * dialect. So a cast is held to the same rule when a dialect writes it, and
 * `authorSqlRefusals` (duckdb_lockdown.ts) refuses to load a model that has
 * one.
 *
 * The registry is module state of one thread. Importing this file is what
 * applies the check there, so every file that makes a Malloy `Runtime` imports
 * it (pinned by native_type_names.spec.ts).
 */

import { getDialect, MalloyError } from "@malloydata/malloy";

/** Every dialect Malloy registers (pinned by native_type_names.spec.ts). */
export const NATIVE_TYPE_DIALECTS = [
   "postgres",
   "standardsql",
   "duckdb",
   "snowflake",
   "trino",
   "presto",
   "mysql",
   "databricks",
   "sqlserver",
] as const;

/** Types that hold other types, with their fields or elements in brackets. */
const CONTAINERS = new Set([
   "array",
   "kllsketch",
   "map",
   "object",
   "period",
   "qdigest",
   "range",
   "row",
   "struct",
   "tdigest",
   "tuple",
   "union",
   "vector",
]);

/** Scalar types whose name is more than one word, longest first. */
const PHRASES = [
   "national character varying",
   "national char varying",
   "character large object",
   "binary large object",
   "char large object",
   "national character",
   "national varchar",
   "national text",
   "nchar varying",
   "nchar varchar",
   "character varying",
   "double precision",
   "unsigned integer",
   "binary varying",
   "signed integer",
   "national char",
   "char varying",
   "unsigned int",
   "bit varying",
   "signed int",
].map((phrase) => phrase.split(" "));

/** What may follow a scalar type and its parameters. */
const TAILS = [
   "with local time zone",
   "without time zone",
   "with time zone",
].map((tail) => tail.split(" "));

const INTERVAL_UNITS = new Set([
   "year",
   "quarter",
   "month",
   "week",
   "day",
   "hour",
   "minute",
   "second",
]);

/** Types whose name may be followed by a character set or a collation. */
const TEXT = new Set([
   "char",
   "character",
   "nchar",
   "string",
   "text",
   "varchar",
]);

/** What a PostGIS column's type is held to, and Databricks's `any`. */
const SHAPE =
   /^(any|(geometry|point|linestring|polygon|multipoint|multilinestring|multipolygon|geometrycollection|circularstring|compoundcurve|curvepolygon|multicurve|multisurface|polyhedralsurface|triangle|tin|nurbscurve)(z|m|zm)?)$/;

/** Deeper than a real type nests, and shallow enough to read recursively. */
const MAX_DEPTH = 32;

const WORD = /^[a-z_]\w*$/;
const NUMBER = /^\d+$/;

/** Whether `name` reads as one SQL type and nothing else. */
export function isOneNativeType(name: string): boolean {
   const tokens = name.toLowerCase().match(/\w+|[^\w\s]/g) ?? [];
   let at = 0;
   const take = (...words: string[]): boolean => {
      if (!words.every((word, i) => tokens[at + i] === word)) return false;
      at += words.length;
      return true;
   };
   const takeIf = (test: (token: string) => boolean): boolean => {
      if (at >= tokens.length || !test(tokens[at])) return false;
      at++;
      return true;
   };
   const word = () => takeIf((token) => WORD.test(token));
   const number = () => takeIf((token) => NUMBER.test(token));

   /** `(10)`, `(38, 9)`, `(max)`, and DuckDB's `()` and `(10,)`. */
   const parameters = (): boolean => {
      if (!take("(") || take(")")) return true;
      if (!take("max")) {
         do {
            if (!number()) return false;
         } while (take(",") && tokens[at] !== ")");
      }
      return take(")");
   };
   /** `(4326)`, `(Point)` or `(PointZ, 4326)`. */
   const shape = (): boolean => {
      if (!take("(")) return true;
      if (takeIf((token) => SHAPE.test(token))) {
         if (take(",") && !number()) return false;
      } else if (!number()) {
         return false;
      }
      return take(")");
   };
   /** SQL Server's `(schemas)` or `(content schemas)`. */
   const xmlSchemas = (): boolean => {
      if (!take("(")) return true;
      if (tokens[at + 1] !== ")" && !take("content")) take("document");
      return word() && take(")");
   };
   /** MySQL's character set, or Databricks's collation. */
   const textEnding = (): boolean => {
      if (take("collate")) return word();
      take("binary");
      if (take("character", "set") || take("charset")) {
         if (!word()) return false;
      } else if (!take("ascii") && !take("unicode")) {
         take("byte");
      }
      take("binary");
      return true;
   };
   const interval = (): boolean => {
      const unit = () => takeIf((token) => INTERVAL_UNITS.has(token));
      if (unit()) {
         if (!parameters()) return false;
         return !take("to") || (unit() && parameters());
      }
      return parameters();
   };
   const scalar = (): boolean => {
      if (take("interval")) return interval();
      if (take("geometry") || take("geography")) return shape();
      if (take("xml")) return xmlSchemas();
      const text = TEXT.has(tokens[at]);
      if (!PHRASES.some((phrase) => take(...phrase)) && !word()) return false;
      if (!parameters()) return false;
      if (text) return textEnding();
      TAILS.some((tail) => take(...tail));
      return true;
   };
   /** `int[]`, `int[3][]` and Postgres's `integer array[4]`. */
   const arrays = (): boolean => {
      take("array");
      while (take("[")) {
         number();
         if (!take("]")) return false;
      }
      return true;
   };
   const type = (depth: number): boolean => {
      if (depth > MAX_DEPTH) return false;
      const open = tokens[at + 1];
      if (CONTAINERS.has(tokens[at]) && (open === "(" || open === "<")) {
         const sized = tokens[at] === "vector";
         at += 2;
         const close = open === "(" ? ")" : ">";
         if (take(close)) return arrays();
         do {
            if (!(sized && number()) && !element(depth + 1)) return false;
         } while (take(","));
         if (!take(close)) return false;
      } else if (!scalar()) {
         return false;
      }
      return arrays();
   };
   /** A type inside another, with a field's name before it when it has one. */
   const element = (depth: number): boolean => {
      const start = at;
      const ended = () => {
         take("not", "null");
         return [",", ")", ">"].includes(tokens[at]);
      };
      if (type(depth) && ended()) return true;
      at = start;
      return word() && type(depth) && ended();
   };
   return type(0) && at === tokens.length;
}

/** The first field name in a Malloy type, at any depth, that is not a plain identifier. */
function oddFieldName(type: unknown): string | undefined {
   const rest = [type];
   while (rest.length > 0) {
      const next = rest.pop();
      if (next === null || typeof next !== "object") continue;
      const { fields, elementTypeDef } = next as {
         fields?: { name: string }[];
         elementTypeDef?: unknown;
      };
      for (const field of fields ?? []) {
         if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(field.name)) return field.name;
         rest.push(field);
      }
      rest.push(elementTypeDef);
   }
   return undefined;
}

/**
 * Why a compiled cast may not be written into SQL, or undefined: its native
 * type name is not one type, or, on BigQuery, a record type's field name is
 * not a plain identifier. Malloy's BigQuery dialect is the one that writes
 * those names unquoted (pinned by native_type_names.spec.ts).
 */
export function invalidCast(
   cast: { dstSQLType?: unknown; dstType?: unknown },
   dialect: string | undefined,
): string | undefined {
   if (typeof cast.dstSQLType === "string") {
      return isOneNativeType(cast.dstSQLType)
         ? undefined
         : `Cast type \`${cast.dstSQLType}\` is invalid: a cast names one ` +
              `SQL type, such as decimal(38,9)`;
   }
   const field =
      dialect === "standardsql" ? oddFieldName(cast.dstType) : undefined;
   return field === undefined
      ? undefined
      : `Field name \`${field}\` is invalid in a cast to a record on ` +
           `BigQuery: use letters, digits and underscores`;
}

for (const name of NATIVE_TYPE_DIALECTS) {
   const dialect = getDialect(name);
   const { validateTypeName, sqlCast } = dialect;
   if (
      typeof validateTypeName !== "function" ||
      typeof sqlCast !== "function"
   ) {
      throw new Error(
         `Malloy's ${name} dialect has no validateTypeName or sqlCast, so ` +
            `native type names cannot be checked`,
      );
   }
   dialect.validateTypeName = (sqlType) =>
      validateTypeName.call(dialect, sqlType) && isOneNativeType(sqlType);
   dialect.sqlCast = (query, cast) => {
      const message = invalidCast(cast, name);
      if (message !== undefined) {
         throw new MalloyError(message, [
            { message, severity: "error", code: "invalid-sql-native-type" },
         ]);
      }
      return sqlCast.call(dialect, query, cast);
   };
}
