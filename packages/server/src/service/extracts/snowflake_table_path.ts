// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Snowflake's names, as an extract reads them: a table path
 * (`database.schema.table`) split by Snowflake's identifier rules, and a
 * connection's database or schema as the catalog spells it.
 *
 * A bare identifier is case-insensitive and stored upper-cased
 * (`analytics` is `ANALYTICS`); a double-quoted one is exact, with `""` for
 * a literal `"`, and may hold a dot (`"my.db"`). So a path is never split on
 * its dots alone: `"my.db".public.orders` names three parts, not four.
 * The grammar is the connector's own (`@malloydata/db-snowflake`,
 * `parseSnowflakeTableName`, which it does not export).
 */

/** One part of a Snowflake name. */
export interface SnowflakeIdentifier {
   /** The name as the catalog stores it: a bare part upper-cased, a quoted part as written. */
   readonly literal: string;
   /** The part as SQL: a bare part upper-cased, a quoted part quoted. */
   readonly sql: string;
   readonly quoted: boolean;
}

const BARE = /^[A-Za-z_][A-Za-z0-9_$]*/;
const QUOTED = /^"(?:[^"]|"")*"/;

/** The parts of `path`, or undefined when it is not a well-formed dotted name. */
export function snowflakeNameParts(
   path: string,
): SnowflakeIdentifier[] | undefined {
   const parts: SnowflakeIdentifier[] = [];
   let rest = path.trim();
   for (;;) {
      const quoted = QUOTED.exec(rest);
      if (quoted) {
         const literal = quoted[0].slice(1, -1).replace(/""/g, '"');
         if (literal === "") return undefined;
         parts.push({
            literal,
            sql: `"${literal.replace(/"/g, '""')}"`,
            quoted: true,
         });
         rest = rest.slice(quoted[0].length);
      } else {
         const bare = BARE.exec(rest);
         if (!bare) return undefined;
         const literal = bare[0].toUpperCase();
         parts.push({ literal, sql: literal, quoted: false });
         rest = rest.slice(bare[0].length);
      }
      rest = rest.trimStart();
      if (rest === "") return parts;
      if (!rest.startsWith(".")) return undefined;
      rest = rest.slice(1).trimStart();
   }
}

/** A table path's parts, named; undefined when it is not one to three parts. */
export function snowflakeTablePath(path: string):
   | {
        readonly database?: SnowflakeIdentifier;
        readonly schema?: SnowflakeIdentifier;
        readonly table: SnowflakeIdentifier;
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
 * name: one identifier by the rules above (`analytics` is `ANALYTICS`,
 * `"Analytics"` is `Analytics`), a string. A value that is not one
 * identifier is kept as written, as `{ raw: value }`: an object, so no
 * identifier's name, a quoted one included (`"raw:my-db"`), can equal it.
 * Undefined for an unset or blank setting.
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
