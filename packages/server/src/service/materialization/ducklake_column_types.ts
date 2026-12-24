// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The type Publisher stores a DuckLake column as, where DuckDB 2.0 reads a
 * value as a type of its own that DuckDB 1.x did not have. No I/O.
 *
 * - An untyped `NULL`, a list with no element and a Parquet column of no
 *   type are `"NULL"`; 1.x called them `INTEGER`. A field that is null in
 *   every row of a JSON file is `"NULL"` too; 1.x called it `JSON`.
 * - A Parquet timestamp in nanoseconds and in UTC is `TIMESTAMPTZ_NS`; 1.x
 *   read it as `TIMESTAMP WITH TIME ZONE`, cut to the microsecond.
 *
 * A catalog of format 1.0 holds neither, and every catalog a DuckDB 1.x
 * server made is 1.0. So a build or a load writes the type 1.x wrote, inside
 * lists, structs and maps as well, and on a 1.1 catalog too: a column's type,
 * and so an answer, does not depend on the catalog's format, and the next
 * delta or load still fits the table.
 */

import { doubledQuoteString, quoteIdentifier } from "../core/quoting";
import { STORAGE_DIALECT } from "./domain/dialect";
import { type DuckdbType, parseDuckdbType } from "./domain/duckdb_type";
import { fromSubselect } from "./subselect";

/** What a column of no type is stored as: `JSON` when a JSON reader found it null in every row. */
export type UntypedAs = "INTEGER" | "JSON";

/** A JSON reader, or a file DuckDB reads by its JSON extension. */
const JSON_READ =
   /\bread_(?:nd)?json(?:_auto)?\s*\(|\.(?:json|jsonl|ndjson)(?:\.\w+)?['"]/i;

/**
 * What `sql`'s untyped columns are stored as. DuckDB does not say which part
 * of a query a `"NULL"` column comes from, so a query that reads a JSON file
 * has them all as `JSON`, a literal `NULL` beside the file included.
 */
export function untypedAs(sql: string): UntypedAs {
   return JSON_READ.test(sql) ? "JSON" : "INTEGER";
}

const ZONED_NS = "TIMESTAMPTZ_NS";
const ZONED = "TIMESTAMP WITH TIME ZONE";

const quoted = (name: string) => quoteIdentifier(name, STORAGE_DIALECT);

/** Whether `t` is, or holds, a type named `name`. */
function holds(t: DuckdbType, name: string): boolean {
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

function storedText(t: DuckdbType, untyped: UntypedAs): string {
   switch (t.kind) {
      case "named":
         if (t.name === "NULL") return untyped;
         return t.name === ZONED_NS ? ZONED : t.text;
      case "list":
         return `${storedText(t.element, untyped)}[${t.size ?? ""}]`;
      case "struct":
         return `STRUCT(${t.fields
            .map((f) => `${quoted(f.name)} ${storedText(f.type, untyped)}`)
            .join(", ")})`;
      case "opaque":
         return t.map
            ? `MAP(${storedText(t.map.key, untyped)}, ${storedText(t.map.value, untyped)})`
            : t.text;
   }
}

/** `type` parsed, when it holds a type that is stored as another. */
function changed(type: string): DuckdbType | undefined {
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

/** The type a column that `DESCRIBE` calls `type` is stored as. */
export function ducklakeColumnType(type: string, untyped: UntypedAs): string {
   const t = changed(type);
   return t ? storedText(t, untyped) : type;
}

/**
 * `e`, of type `t`, with each `TIMESTAMPTZ_NS` in it cut to the microsecond
 * as DuckDB 1.x's reader cut it, toward zero. A plain cast rounds, so a row
 * written by 1.x and read again would look changed.
 */
function cutToMicroseconds(e: string, t: DuckdbType, depth = 0): string {
   if (!holds(t, ZONED_NS)) return e;
   const x = `__t${depth}`;
   const part = (of: string, name: string, type: DuckdbType) =>
      cutToMicroseconds(
         `struct_extract(${of}, ${doubledQuoteString(name)})`,
         type,
         depth + 1,
      );
   switch (t.kind) {
      case "named": {
         const zoned = `CAST(${e} AS ${ZONED})`;
         return `CASE WHEN isfinite(${zoned}) THEN make_timestamptz(epoch_ns(${e}) // 1000) ELSE ${zoned} END`;
      }
      case "list":
         return `list_transform(${e}, lambda ${x}: ${cutToMicroseconds(x, t.element, depth + 1)})`;
      case "struct":
         return `CASE WHEN ${e} IS NULL THEN NULL ELSE struct_pack(${t.fields
            .map((f) => `${quoted(f.name)} := ${part(e, f.name, f.type)}`)
            .join(", ")}) END`;
      case "opaque":
         return `map_from_entries(list_transform(map_entries(${e}), lambda ${x}: struct_pack(k := ${part(x, "key", t.map!.key)}, v := ${part(x, "value", t.map!.value)})))`;
   }
}

/**
 * `e`, a value of the type `DESCRIBE` calls `type`, as the type it is stored
 * as; undefined when that is the type it has.
 */
export function ducklakeColumnValue(
   e: string,
   type: string,
   untyped: UntypedAs,
): string | undefined {
   const t = changed(type);
   return t
      ? `CAST(${cutToMicroseconds(e, t)} AS ${storedText(t, untyped)})`
      : undefined;
}

/**
 * `selectSQL`, whose columns `DESCRIBE` lists as `described`, with each
 * column as the type it is stored as; `selectSQL` itself when all are already.
 */
export function selectAsStored(
   selectSQL: string,
   described: readonly { name: string; type: string }[],
   untyped: UntypedAs = untypedAs(selectSQL),
): string {
   const casts = described.flatMap(({ name, type }) => {
      const value = ducklakeColumnValue(`__c.${quoted(name)}`, type, untyped);
      return value ? [`${value} AS ${quoted(name)}`] : [];
   });
   return casts.length === 0
      ? selectSQL
      : `SELECT * REPLACE (${casts.join(", ")}) ${fromSubselect(selectSQL, "__c")}`;
}
