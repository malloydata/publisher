// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Snowflake's names, as an extract reads them: a table path
 * (`database.schema.table`) read strictly by Snowflake's identifier rules
 * (`quoting.ts`), and a connection's database or schema as the catalog
 * spells it. A bare part is stored upper-cased (`analytics` is
 * `ANALYTICS`); a double-quoted one is exact and may hold a dot, so
 * `"my.db".public.orders` names three parts, not four.
 */

import { TablePath } from "../quoting";

/** One part of a Snowflake name. */
export interface SnowflakeName {
   /** The name as the catalog stores it: a bare part upper-cased, a quoted part as written. */
   readonly literal: string;
   readonly quoted: boolean;
}

/** The parts of `path`, or undefined when it is not a well-formed dotted name. */
export function snowflakeNameParts(path: string): SnowflakeName[] | undefined {
   return TablePath.parse(path, "snowflake", { strict: true })?.map((p) => ({
      literal: p.quoted
         ? p.value
         : TablePath.foldUnquoted(p.value, "snowflake"),
      quoted: p.quoted,
   }));
}

/** A table path's parts, named; undefined when it is not one to three parts. */
export function snowflakeTablePath(path: string):
   | {
        readonly database?: SnowflakeName;
        readonly schema?: SnowflakeName;
        readonly table: SnowflakeName;
     }
   | undefined {
   const parts = snowflakeNameParts(path);
   if (!parts || parts.length > 3) return undefined;
   const [table, schema, database] = [...parts].reverse();
   return {
      ...(database ? { database } : {}),
      ...(schema ? { schema } : {}),
      table,
   };
}

/**
 * A connection's `database` or `schema` setting as the catalog stores the
 * name: one identifier (`analytics` is `ANALYTICS`, `"Analytics"` is
 * `Analytics`), a string. A value that is not one identifier is kept as
 * written, as `{ raw: value }`: an object, so no identifier's name, a quoted
 * one included (`"raw:my-db"`), can equal it. Undefined for an unset or
 * blank setting.
 */
export function snowflakeSettingName(
   value: string | null | undefined,
): string | { readonly raw: string } | undefined {
   if (value === undefined || value === null || value.trim() === "") {
      return undefined;
   }
   const parts = snowflakeNameParts(value);
   return parts && parts.length === 1
      ? parts[0].literal
      : { raw: value.trim() };
}
