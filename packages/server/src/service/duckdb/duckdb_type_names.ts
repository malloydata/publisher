// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The column types DuckDB 2.0 names otherwise than DuckDB 1.x did, for a
 * file or a query that did not change:
 *
 * - a value of no type (a literal `NULL`, a Parquet column of no type) is
 *   `"NULL"`; 1.x called it `INTEGER`. A JSON field that is null in every
 *   row is `"NULL"` too; 1.x called it `JSON`.
 * - a Parquet timestamp in UTC nanoseconds is `TIMESTAMPTZ_NS`; 1.x called it
 *   `TIMESTAMP WITH TIME ZONE`. A Parquet time in nanoseconds is `TIME_NS`,
 *   then `TIME`.
 *
 * A Malloy schema read (duckdb_schema_names.ts) has these named as 1.x did, a
 * `TIME_NS` only outside a table (1.x had the type there). Malloy knows none
 * of these names: it reads such a column, and a whole record with such a member, as
 * `sql native`, which has no `.day` and no fields, and which answers as text
 * in the server's time zone. The binding check
 * (inputs/duckdb_contract_types.ts) compares them.
 */

import {
   untypedAs,
   ZONED,
   ZONED_NS,
} from "../materialization/domain/ducklake_type";
import { isTableHandle } from "./duckdb_file_names";

/**
 * A quoted span, or a word that may be a type. `TIMESTAMP WITH TIME ZONE` is
 * one word here.
 */
const TOKEN =
   /'(?:[^']|'')*'|"(?:[^"]|"")*"|TIMESTAMP WITH TIME ZONE|[A-Za-z_][A-Za-z0-9_]*/g;

/**
 * `type`, as `DESCRIBE` spells it, with each type in `names` renamed, at any
 * depth. Never an enum's label, nor a struct member's name, which a type
 * follows.
 */
export function renamedTypes(
   type: string,
   names: Readonly<Record<string, string>>,
): string {
   return type.replace(TOKEN, (token, at: number) => {
      const name = token === '"NULL"' ? "NULL" : token;
      const standsAsType = /^\s*(?:$|[),[])/.test(
         type.slice(at + token.length),
      );
      return standsAsType && Object.hasOwn(names, name) ? names[name] : token;
   });
}

/** What 1.x named each renamed type of what `read` reads: a table path, or a `.sql()` source's SELECT. */
export function duckdb1Names(
   read: { handle: string } | { sql: string },
): Record<string, string> {
   const names: Record<string, string> = {
      NULL: untypedAs("sql" in read ? read.sql : `'${read.handle}'`),
      [ZONED_NS]: ZONED,
   };
   return "handle" in read && isTableHandle(read.handle)
      ? names
      : { ...names, TIME_NS: "TIME" };
}

/**
 * Where a schema read here keeps {@link renamedColumnsOf}: a hidden field, so
 * neither a copy, its JSON nor a compile sees it.
 */
export const RENAMED = Symbol("columns whose DuckDB types were renamed");

/** A schema's columns whose types were renamed, by name, as DuckDB named them. */
export function renamedColumnsOf(
   schema: unknown,
): ReadonlyMap<string, string> | undefined {
   return (
      schema as { [RENAMED]?: ReadonlyMap<string, string> } | null | undefined
   )?.[RENAMED];
}
