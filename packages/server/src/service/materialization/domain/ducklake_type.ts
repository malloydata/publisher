// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The type a DuckLake column is stored as where DuckDB 2.0 names one that
 * DuckDB 1.x did not have: `"NULL"` and `TIMESTAMPTZ_NS`. Which, and why, is
 * in ducklake_column_types.ts, which writes the values.
 */

import { type DuckdbType, parseDuckdbType } from "./duckdb_type";

/** How a struct's field name is written in a type: the caller's quoting. */
type Quote = (name: string) => string;

/** What a column of no type is stored as: `JSON` when a JSON reader found it null in every row. */
export type UntypedAs = "INTEGER" | "JSON";

/**
 * A JSON reader, or a file DuckDB reads by its JSON extension, a URL's query
 * string after it included. A string constant that ends the same way
 * (`f = 'x.json'`) reads as a file too.
 */
const JSON_READ =
   /\bread_(?:nd)?json(?:_auto)?\s*\(|\.(?:json|jsonl|ndjson)(?:\.\w+)?(?:\?[^'"?]*)?['"]/i;

/**
 * What `sql`'s untyped columns are stored as. DuckDB does not say which part
 * of a query a `"NULL"` column comes from, so a query that reads a JSON file
 * has them all as `JSON`, a literal `NULL` beside the file included.
 */
export function untypedAs(sql: string): UntypedAs {
   return JSON_READ.test(sql) ? "JSON" : "INTEGER";
}

/** DuckDB 2.0's type for a Parquet file's UTC nanoseconds. */
export const ZONED_NS = "TIMESTAMPTZ_NS";
/** What a {@link ZONED_NS} is stored as. */
export const ZONED = "TIMESTAMP WITH TIME ZONE";

/** Whether `t` is, or holds, a type named `name`. */
export function holds(t: DuckdbType, name: string): boolean {
   switch (t.kind) {
      case "named":
         return t.name === name;
      case "list":
         return holds(t.element, name);
      case "struct":
         return t.fields.some((f) => holds(f.type, name));
      case "opaque":
         return (
            t.map !== undefined &&
            (holds(t.map.key, name) || holds(t.map.value, name))
         );
   }
}

/** `t` as it is stored, as DuckDB spells a type. */
export function storedText(
   t: DuckdbType,
   untyped: UntypedAs,
   quoted: Quote,
): string {
   switch (t.kind) {
      case "named":
         if (t.name === "NULL") return untyped;
         return t.name === ZONED_NS ? ZONED : t.text;
      case "list":
         return `${storedText(t.element, untyped, quoted)}[${t.size ?? ""}]`;
      case "struct":
         return `STRUCT(${t.fields
            .map(
               (f) =>
                  `${quoted(f.name)} ${storedText(f.type, untyped, quoted)}`,
            )
            .join(", ")})`;
      case "opaque":
         return t.map
            ? `MAP(${storedText(t.map.key, untyped, quoted)}, ${storedText(t.map.value, untyped, quoted)})`
            : t.text;
   }
}

/** `type` parsed, when it holds a type that is stored as another. */
export function changed(type: string): DuckdbType | undefined {
   // Most columns: no parse.
   if (!type.includes('"NULL"') && !type.includes(ZONED_NS)) return undefined;
   let t: DuckdbType;
   try {
      t = parseDuckdbType(type);
   } catch {
      return undefined;
   }
   return holds(t, "NULL") || holds(t, ZONED_NS) ? t : undefined;
}
