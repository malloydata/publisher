// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query's result columns as Snowflake types them, read at load
 * on one session of the connection's own, with Malloy's session settings
 * (`@malloydata/db-snowflake` sets them on every pooled session, the same
 * settings a `storage=` build's passthrough aligns, run/passthrough/
 * snowflake.ts). Nothing of the caller's text is executed:
 *
 *  - **Types** come from one describe-only statement (snowflake-sdk's
 *    `describeOnly`, `MULTI_STATEMENT_COUNT = 1`): Snowflake compiles
 *    `SELECT * FROM (<sql>) LIMIT 0` and answers its result's row type,
 *    each column's type, precision and scale, without running it, so no
 *    warehouse resumes, no function is called, and no row is read. Malloy's
 *    own types drop the precision and scale. A query the describe-only
 *    statement cannot describe is `extract-origin-unreachable`; it is never
 *    run instead.
 *  - **Collation** comes only from statements Publisher writes itself: a
 *    plain projection of a base table's column is read from
 *    `INFORMATION_SCHEMA.COLUMNS.COLLATION_NAME`, and, where that is NULL,
 *    from the table's effective `DEFAULT_DDL_COLLATION` (`SHOW PARAMETERS
 *    … IN TABLE`), which a column may have taken at its creation; one that
 *    cannot be read is unknown. Any other text column is
 *    unknown, with the reason, so it is declared `compare="exact"` (or the
 *    rewrite infers it).
 *
 * Snowflake gives every `NUMBER` a fixed precision and scale, aggregates and
 * arithmetic included (`SUM` of `NUMBER(10,2)` is `NUMBER(38,2)`), so no
 * Snowflake column is `extract-numeric-unconstrained`; `NUMBER(p,s)` is
 * `DECIMAL(p,s)`, and an integer `NUMBER(p,0)` is `BIGINT` to 18 digits and
 * `HUGEINT` past them, so Malloy types it `bigint` as it types the origin.
 * `TIMESTAMP_NTZ` is `TIMESTAMP`; `TIMESTAMP_LTZ` is `TIMESTAMP` too, its
 * UTC wall clock, so Malloy types the copy `timestamp` as it types the
 * origin; `TIMESTAMP_TZ` is `TIMESTAMP WITH TIME ZONE` (Malloy's
 * `timestamptz` either way), the offset not kept (design §7). Each is held
 * to the microsecond at any declared precision: a value with a digit past
 * the microsecond fails the build (`extract-precision-lost`, a build
 * failure, never a load finding) rather than being stored rounded
 * (snowflake_extract_read.ts). `VARIANT`, `OBJECT`, `ARRAY`, `MAP`,
 * `GEOGRAPHY`, `GEOMETRY`, `BINARY`, `TIME`, `DECFLOAT` and `VECTOR` are
 * refused, each with the cast that maps it where one is known.
 *
 * Every statement is bounded by the describe's deadline.
 */

import type { Connection } from "@malloydata/malloy";
import type { ExtractDescribeColumn } from "../governance/ir/extract_query_shape";
import type { DescribeDeadline } from "./describe_timeout";
import { DescribeTimeoutError } from "./describe_timeout";
import type {
   CastFamily,
   OriginColumn,
   OriginCast,
   OriginType,
   TextComparison,
} from "./extract_types";
import { withSnowflakeSession } from "./snowflake_session";
import { snowflakeTablePath } from "./snowflake_table_path";

/**
 * One column of a result's row type, as snowflake-sdk reports it
 * (`Column.getType()`, `getPrecision()`, `getScale()`): `fixed`, `real`,
 * `text`, `timestamp_ntz`, `geography`, … For a timestamp or a time, the
 * scale is its fractional-second digits.
 */
export interface SnowflakeResultColumn {
   readonly name: string;
   readonly type: string;
   readonly precision?: number | null;
   readonly scale?: number | null;
}

/**
 * What one statement answered: its rows, keyed as Snowflake names its
 * columns, its query id, and, for a describe-only statement, its result's
 * row type.
 */
export interface SnowflakeStatementResult {
   readonly rows: Record<string, unknown>[];
   readonly queryId: string;
   readonly columns?: readonly SnowflakeResultColumn[];
}

/**
 * One session of a Snowflake connection. Each call runs `sql` as exactly
 * one statement (`MULTI_STATEMENT_COUNT = 1`, so text that smuggles a second
 * statement after a `;` is refused by Snowflake, never run), with `binds`,
 * cancelled after `timeoutMs`.
 */
export interface SnowflakeDescribeSession {
   query(
      sql: string,
      binds: readonly string[] | undefined,
      timeoutMs: number,
      /** Compile the statement and return its shape without running it (the driver's `describeOnly`). */
      describeOnly?: boolean,
   ): Promise<SnowflakeStatementResult>;
}

/** A type as {@link snowflakeRowTypeText} writes it (`NUMBER(12,2)`, `TIMESTAMP_NTZ(9)`), split. */
export interface SnowflakeTypeText {
   /** The type's name, upper-cased: `NUMBER`, `TIMESTAMP_NTZ`, `VARCHAR`. */
   readonly base: string;
   /** Its parenthesized arguments, split at the top level: `["12", "2"]`. */
   readonly args: readonly string[];
}

/** `text` split into its name and arguments; undefined when it does not parse. */
export function parseSnowflakeType(
   text: string,
): SnowflakeTypeText | undefined {
   const m =
      /^\s*([A-Za-z_][A-Za-z0-9_]*(?:\s+[A-Za-z_][A-Za-z0-9_]*)*?)\s*(\(|$)/i.exec(
         text,
      );
   if (!m) return undefined;
   const base = m[1].toUpperCase().replace(/\s+/g, " ");
   let rest = text.slice(m[0].length - m[2].length).trim();
   const args: string[] = [];
   if (rest.startsWith("(")) {
      let depth = 0;
      let start = 1;
      let end = -1;
      for (let i = 0; i < rest.length; i++) {
         const ch = rest[i];
         if (ch === "(") depth++;
         else if (ch === ")") {
            depth--;
            if (depth === 0) {
               end = i;
               break;
            }
         } else if (ch === "," && depth === 1) {
            args.push(rest.slice(start, i).trim());
            start = i + 1;
         }
      }
      if (end < 0) return undefined;
      args.push(rest.slice(start, end).trim());
      rest = rest.slice(end + 1).trim();
   }
   return rest === "" ? { base, args } : undefined;
}

/** One rule of a collation's equality that a byte-wise copy does not keep. */
type TextAxis = "case" | "accent" | "trailing spaces" | "leading spaces";

/** Snowflake's collation specifiers, each with the equality rule it changes. */
const SPECIFIERS: Readonly<Record<string, TextAxis[] | "order" | "neutral">> = {
   cs: "neutral",
   as: "neutral",
   ps: "neutral",
   ci: ["case"],
   upper: ["case"],
   lower: ["case"],
   ai: ["accent"],
   rtrim: ["trailing spaces"],
   ltrim: ["leading spaces"],
   trim: ["leading spaces", "trailing spaces"],
   // First-letter preference: which case sorts first, never equality.
   fl: "order",
   fu: "order",
};

/** The specifiers that are also locale tags, read as the locale when they come first. */
const LOCALE_FIRST = new Set(["cs", "as", "ps"]);

/** A locale tag: `en`, `en_US`, `sr_Latn`, `zh_Hant_TW`. */
const LOCALE = /^[a-z]{2,3}(_[a-z0-9]{2,8})*$/i;

/** The words a warning names an axis by. */
const AXIS_WORDS: Readonly<Record<TextAxis, string>> = {
   case: "case-insensitive",
   accent: "accent-insensitive",
   "trailing spaces": "ignoring trailing spaces",
   "leading spaces": "ignoring leading spaces",
};

/**
 * How text under Snowflake collation `spec` compares, as a byte-wise copy
 * changes it:
 *
 *  - none (empty) or `utf8` alone: byte-wise, as Snowflake compares UTF-8
 *    bytes;
 *  - `pi` (punctuation-insensitive): unsupported, since no `compare=` value
 *    declares it (design §7, Q-O): `extract-collation-unsupported`;
 *  - `ci`, `upper`, `lower` (case), `ai` (accent), `rtrim`, `ltrim`, `trim`
 *    (spaces): equality changes, naming each axis;
 *  - a locale with none of those (`en`, `en-cs`, `de-fu`): equality kept,
 *    ordered by the locale, a notice;
 *  - anything this does not know: unknown.
 */
export function snowflakeCollationComparison(
   spec: string | null | undefined,
): TextComparison {
   const raw = (spec ?? "").trim();
   if (raw === "") return { kind: "bytewise" };
   const tokens = raw.toLowerCase().split("-");
   let locale: string | undefined;
   const rest = [...tokens];
   if (rest[0] === "utf8") {
      rest.shift();
   } else if (
      rest[0] !== undefined &&
      (!(rest[0] in SPECIFIERS) || LOCALE_FIRST.has(rest[0])) &&
      rest[0] !== "pi" &&
      LOCALE.test(rest[0])
   ) {
      // `cs` (Czech), `as` (Assamese) and `ps` (Pashto) are locales as well
      // as specifiers: first, they are the locale, which orders text (a
      // notice), never the byte-wise default a lone specifier would be.
      locale = rest.shift();
   }
   const axes = new Set<TextAxis>();
   let punctuation = false;
   for (const t of rest) {
      if (t === "pi") {
         punctuation = true;
         continue;
      }
      const s = SPECIFIERS[t];
      if (s === undefined) {
         return {
            kind: "unknown",
            reason: `its collation '${raw}' names '${t}', which this describe does not know`,
         };
      }
      if (Array.isArray(s)) for (const a of s) axes.add(a);
   }
   if (punctuation) {
      return {
         kind: "unsupported",
         collation: raw,
      };
   }
   if (axes.size > 0) {
      const ordered = (
         ["case", "accent", "leading spaces", "trailing spaces"] as const
      ).filter((a) => axes.has(a));
      return {
         kind: "equality",
         reason: `compares under the collation '${raw}' (${ordered.map((a) => AXIS_WORDS[a]).join(", ")})`,
      };
   }
   if (locale !== undefined) {
      return { kind: "order", collation: `the collation '${raw}'` };
   }
   return { kind: "bytewise" };
}

/** Snowflake's widest NUMBER, and DuckDB's widest DECIMAL. */
const MAX_PRECISION = 38;

/** The text types. */
const TEXT = new Set([
   "VARCHAR",
   "TEXT",
   "STRING",
   "CHAR",
   "CHARACTER",
   "NCHAR",
   "NVARCHAR",
   "NVARCHAR2",
   "CHAR VARYING",
   "NCHAR VARYING",
]);

/** The value-holding text a cast to `VARCHAR` gives, for a fix's note. */
const VARCHAR_CAST: OriginCast = {
   cast: '::"VARCHAR"',
   changesValues: true,
   note: "the extract holds the value's text (a string as itself, anything else as JSON), not the original type",
};

/** Each unmapped type's fix, when one is known. */
const UNMAPPED: Readonly<Record<string, OriginCast | null>> = {
   VARIANT: VARCHAR_CAST,
   OBJECT: VARCHAR_CAST,
   ARRAY: VARCHAR_CAST,
   MAP: VARCHAR_CAST,
   GEOGRAPHY: {
      cast: "st_aswkt",
      template: "st_aswkt!string({})",
      changesValues: true,
      note: "the extract holds the shape as well-known text (ST_ASWKT), not as a geospatial value",
   },
   GEOMETRY: {
      cast: "st_aswkt",
      template: "st_aswkt!string({})",
      changesValues: true,
      note: "the extract holds the shape as well-known text (ST_ASWKT), not as a geospatial value",
   },
   BINARY: {
      cast: "to_varchar",
      template: "to_varchar!string({}, 'HEX')",
      changesValues: true,
      note: "the extract holds the bytes as hexadecimal text",
   },
   VARBINARY: {
      cast: "to_varchar",
      template: "to_varchar!string({}, 'HEX')",
      changesValues: true,
      note: "the extract holds the bytes as hexadecimal text",
   },
   TIME: {
      cast: "to_varchar",
      template: "to_varchar!string({}, 'HH24:MI:SS.FF9')",
      changesValues: true,
      note: "the extract holds the time of day as text, to the nanosecond",
   },
   DECFLOAT: {
      cast: '::"NUMBER(38,9)"',
      changesValues: true,
      note: "rounds to 9 decimal places at the origin, and fails there on a value past 29 integer digits",
   },
   // A fixed-length array of numbers: no cast to a type an extract holds is
   // known to apply to it.
   VECTOR: null,
};

/** The type of every cast a Snowflake fix writes (`::"<type>"`), by what it does to the value. */
export const SNOWFLAKE_CAST_TYPES: Readonly<Record<string, CastFamily>> = {
   VARCHAR: "text",
   "NUMBER(p,s)": "numeric",
};

/** Every expression a Snowflake fix writes in place of a cast, by what it does to the value. */
export const SNOWFLAKE_TEMPLATES: Readonly<Record<string, CastFamily>> =
   Object.fromEntries(
      Object.values(UNMAPPED).flatMap((fix) =>
         fix?.template !== undefined ? [[fix.template, "text"]] : [],
      ),
   );

/** The timestamp types, each with the DuckDB type it is held as at microsecond precision. */
const TIMESTAMPS: Readonly<Record<string, string>> = {
   TIMESTAMP_NTZ: "TIMESTAMP",
   DATETIME: "TIMESTAMP",
   // An instant Malloy types `timestamp`, as it types NTZ (its UTC session pin
   // makes the two alike): held as its UTC wall clock, so the copy is a
   // `timestamp` too. The read converts it at the origin.
   TIMESTAMP_LTZ: "TIMESTAMP",
   // Malloy types it `timestamptz`, as DuckDB's TIMESTAMPTZ reads. The offset
   // is not kept, as a `storage=` copy does not keep it.
   TIMESTAMP_TZ: "TIMESTAMP WITH TIME ZONE",
};

/**
 * The described type `text` as an {@link OriginType}, a text column's
 * comparison from `strings`.
 */
export function snowflakeOriginType(
   text: string,
   strings: () => TextComparison,
): OriginType {
   const origin = text.trim();
   const t = parseSnowflakeType(origin);
   if (!t) return { kind: "unmapped", origin, fix: VARCHAR_CAST };
   const base = t.base;
   if (base === "NUMBER" || base === "DECIMAL" || base === "NUMERIC") {
      // A row type that does not report both is not guessed at: a default
      // scale of 0 would store a fraction rounded.
      if (t.args.length !== 2) {
         return {
            kind: "unmapped",
            origin: `${origin}, its precision and scale not reported`,
         };
      }
      const p = Number(t.args[0]);
      const s = Number(t.args[1]);
      if (
         Number.isInteger(p) &&
         Number.isInteger(s) &&
         p >= 1 &&
         p <= MAX_PRECISION &&
         s >= 0 &&
         s <= p
      ) {
         // An integer keeps Malloy's `bigint` type, as live reads it: BIGINT
         // holds every NUMBER(18,0), HUGEINT every NUMBER(38,0).
         const duckdb =
            s > 0 ? `DECIMAL(${p},${s})` : p <= 18 ? "BIGINT" : "HUGEINT";
         return { kind: "scalar", origin, duckdb };
      }
      return { kind: "unmapped", origin, fix: VARCHAR_CAST };
   }
   if (
      base === "FLOAT" ||
      base === "FLOAT4" ||
      base === "FLOAT8" ||
      base === "DOUBLE" ||
      base === "DOUBLE PRECISION" ||
      base === "REAL"
   ) {
      return { kind: "scalar", origin, duckdb: "DOUBLE" };
   }
   if (base === "BOOLEAN") return { kind: "scalar", origin, duckdb: "BOOLEAN" };
   if (base === "DATE") return { kind: "scalar", origin, duckdb: "DATE" };
   if (TEXT.has(base)) {
      return {
         kind: "scalar",
         origin,
         duckdb: "VARCHAR",
         text: strings(),
      };
   }
   const ts = TIMESTAMPS[base];
   if (ts !== undefined) {
      // Snowflake declares nanoseconds by default (`TIMESTAMP_NTZ(9)`, and
      // every `::TIMESTAMP_NTZ` Malloy writes), where DuckDB holds
      // microseconds. The type maps; a value with a digit past the
      // microsecond fails the build instead of being stored rounded
      // (snowflake_extract_read.ts, `subMicrosecondFindings`).
      const precision = t.args[0] === undefined ? 9 : Number(t.args[0]);
      if (Number.isInteger(precision) && precision >= 0 && precision <= 9) {
         return { kind: "scalar", origin, duckdb: ts };
      }
      return { kind: "unmapped", origin, fix: VARCHAR_CAST };
   }
   const fix = UNMAPPED[base];
   if (fix === null) return { kind: "unmapped", origin };
   return { kind: "unmapped", origin, fix: fix ?? VARCHAR_CAST };
}

/** A row's value under `key`, whatever case Snowflake named the column in. */
function field(row: Record<string, unknown>, key: string): unknown {
   if (key in row) return row[key];
   const lower = key.toLowerCase();
   for (const [k, v] of Object.entries(row)) {
      if (k.toLowerCase() === lower) return v;
   }
   return undefined;
}

/**
 * `sql` as the body of a subquery: trailing semicolons and space dropped,
 * and closed on a line of its own, so a trailing `--` comment ends before
 * the wrapper's `)`.
 */
function bodyOf(sql: string): string {
   return sql.replace(/[\s;]+$/, "");
}

/** The describe's statement for `sql`, compiled describe-only, never run. */
export function snowflakeDescribeSql(sql: string): string {
   return `SELECT * FROM (\n${bodyOf(sql)}\n) LIMIT 0`;
}

/** Whether a row-type column reports `value` as a whole number. */
function isDigits(value: number | null | undefined): value is number {
   return typeof value === "number" && Number.isInteger(value);
}

/** A row-type column's digits, or `fallback` when it reports none. */
function digits(value: number | null | undefined, fallback: number): number {
   return typeof value === "number" && Number.isInteger(value)
      ? value
      : fallback;
}

/**
 * A row-type column's type, written as Snowflake writes a type
 * (`NUMBER(12,2)`, `TIMESTAMP_NTZ(9)`, `VARCHAR`), for
 * {@link snowflakeOriginType}. A fractional-second scale it does not report
 * reads as 9, Snowflake's default, which the build checks.
 */
export function snowflakeRowTypeText(c: SnowflakeResultColumn): string {
   const t = c.type.toLowerCase();
   switch (t) {
      case "fixed":
         // Both, or neither: snowflakeOriginType refuses a bare NUMBER.
         return isDigits(c.precision) && isDigits(c.scale)
            ? `NUMBER(${c.precision},${c.scale})`
            : "NUMBER";
      case "real":
         return "FLOAT";
      case "text":
         return "VARCHAR";
      case "time":
      case "timestamp_ntz":
      case "timestamp_ltz":
      case "timestamp_tz":
         return `${t.toUpperCase()}(${digits(c.scale, 9)})`;
      default:
         return t.toUpperCase();
   }
}

/**
 * `sql` run on `session` within `deadline`: nothing is issued once the
 * deadline has passed, and the statement is cancelled at what remains.
 */
function run(
   session: SnowflakeDescribeSession,
   deadline: DescribeDeadline,
   what: string,
   sql: string,
   binds?: readonly string[],
   describeOnly = false,
): Promise<SnowflakeStatementResult> {
   return deadline.bound(
      what,
      session.query(sql, binds, deadline.left(what), describeOnly),
   );
}

/**
 * One base table's column collations, by column name (null: its catalog
 * names none), and how a column whose catalog names none compares; or why
 * they are unknown.
 */
type TableCollations =
   | {
        readonly columns: ReadonlyMap<string, string | null>;
        /** How a column with no catalog collation compares, read once when one is needed. */
        readonly unnamed: () => Promise<TextComparison>;
     }
   | { readonly unknown: string };

/** A Snowflake identifier, always double-quoted, as the catalog stores the name. */
function quotedName(literal: string): string {
   return `"${literal.replace(/"/g, '""')}"`;
}

/**
 * How a column of the table `fqn` whose `COLLATION_NAME` is NULL compares:
 * it may still have taken a collation from `DEFAULT_DDL_COLLATION`, set on
 * the account, the database, the schema or the table, so the table's
 * effective value is read (`SHOW PARAMETERS … IN TABLE`, Publisher's own
 * statement, its names quoted). Empty: byte-wise. Set: that collation.
 * Unreadable: unknown, never byte-wise.
 */
async function unnamedComparison(
   session: SnowflakeDescribeSession,
   deadline: DescribeDeadline,
   fqn: string,
   tablePath: string,
): Promise<TextComparison> {
   let rows: Record<string, unknown>[];
   try {
      rows = (
         await run(
            session,
            deadline,
            `DEFAULT_DDL_COLLATION of ${tablePath}`,
            `SHOW PARAMETERS LIKE 'DEFAULT_DDL_COLLATION' IN TABLE ${fqn}`,
         )
      ).rows;
   } catch (err) {
      if (err instanceof DescribeTimeoutError) throw err;
      return {
         kind: "unknown",
         reason: `its catalog names no collation, and its table's DEFAULT_DDL_COLLATION could not be read: ${err instanceof Error ? err.message : String(err)}`,
      };
   }
   const row = rows.find(
      (r) =>
         String(field(r, "key") ?? "").toUpperCase() ===
         "DEFAULT_DDL_COLLATION",
   );
   const value = row ? field(row, "value") : undefined;
   if (value === undefined || value === null) {
      return {
         kind: "unknown",
         reason:
            "its catalog names no collation, and its table's DEFAULT_DDL_COLLATION was not reported",
      };
   }
   return snowflakeCollationComparison(String(value));
}

/**
 * The collation of each column of the table `tablePath` names, from its
 * database's `INFORMATION_SCHEMA`, when it is a base table. The statement is
 * Publisher's own; the table's parts are bound, never spliced, but its
 * database, which a bind cannot name, is written as an identifier.
 */
async function tableCollations(
   session: SnowflakeDescribeSession,
   deadline: DescribeDeadline,
   tablePath: string,
): Promise<TableCollations> {
   const named = snowflakeTablePath(tablePath);
   if (!named?.database || !named.schema) {
      return { unknown: `its table ${tablePath} is not named in full` };
   }
   const db = named.database.sql;
   let rows: Record<string, unknown>[];
   try {
      rows = (
         await run(
            session,
            deadline,
            `INFORMATION_SCHEMA of ${tablePath}`,
            `SELECT c.COLUMN_NAME AS "column", c.COLLATION_NAME AS "collation", t.TABLE_TYPE AS "table_type" FROM ${db}.INFORMATION_SCHEMA.COLUMNS c JOIN ${db}.INFORMATION_SCHEMA.TABLES t ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ?`,
            [named.schema.literal, named.table.literal],
         )
      ).rows;
   } catch (err) {
      if (err instanceof DescribeTimeoutError) throw err;
      return {
         unknown: `its table's INFORMATION_SCHEMA could not be read: ${err instanceof Error ? err.message : String(err)}`,
      };
   }
   if (rows.length === 0) {
      return { unknown: `its table ${tablePath} is not in INFORMATION_SCHEMA` };
   }
   const type = String(field(rows[0], "table_type") ?? "");
   if (type.toUpperCase() !== "BASE TABLE") {
      return {
         unknown: `its table ${tablePath} is a ${type.toLowerCase() || "relation"}, not a base table, whose columns' collations its catalog may not state`,
      };
   }
   const columns = new Map<string, string | null>();
   for (const r of rows) {
      const c = field(r, "collation");
      columns.set(
         String(field(r, "column")),
         c === null || c === undefined || String(c) === "" ? null : String(c),
      );
   }
   const fqn = [named.database, named.schema, named.table]
      .map((part) => quotedName(part.literal))
      .join(".");
   let unnamed: Promise<TextComparison> | undefined;
   return {
      columns,
      unnamed: () =>
         (unnamed ??= unnamedComparison(session, deadline, fqn, tablePath)),
   };
}

/** Why a text column that is not a plain projection is unknown. */
export const SNOWFLAKE_COMPUTED_TEXT_UNKNOWN =
   "its collation is read only from its table's catalog, and the column is not a plain projection of a table column";

/**
 * Each output column of `sql` (Malloy's compiled SQL for a Snowflake
 * origin) as Snowflake types it, through `session`. `shapes` are the query's
 * IR, by output name. Throws when the describe-only statement cannot
 * describe the query (the caller reports `extract-origin-unreachable`), and
 * a {@link DescribeTimeoutError} when the describe outlasts `deadline`.
 *
 * A text column that is a plain projection of a table column is judged by
 * that column's `INFORMATION_SCHEMA` collation, or, when that names none,
 * by its table's effective `DEFAULT_DDL_COLLATION`; any other is unknown.
 */
export async function describeSnowflakeColumns(
   session: SnowflakeDescribeSession,
   sql: string,
   shapes: ReadonlyMap<string, ExtractDescribeColumn>,
   deadline: DescribeDeadline,
): Promise<OriginColumn[]> {
   const described = await run(
      session,
      deadline,
      "the describe",
      snowflakeDescribeSql(sql),
      undefined,
      true,
   );
   const rowType = described.columns ?? [];
   if (rowType.length === 0) {
      throw new Error("the describe-only statement returned no columns");
   }
   const tables = new Map<string, Promise<TableCollations>>();
   const out: OriginColumn[] = [];
   for (const c of rowType) {
      const shape = shapes.get(c.name);
      const projection =
         shape?.projection?.kind === "table" ? shape.projection : undefined;
      let isText = false;
      let type = snowflakeOriginType(snowflakeRowTypeText(c), () => {
         isText = true;
         return { kind: "unknown", reason: SNOWFLAKE_COMPUTED_TEXT_UNKNOWN };
      });
      if (isText && projection && type.kind === "scalar") {
         let read = tables.get(projection.tablePath);
         if (!read) {
            read = tableCollations(session, deadline, projection.tablePath);
            tables.set(projection.tablePath, read);
         }
         const found = await read;
         const named =
            "unknown" in found
               ? undefined
               : found.columns.get(projection.column);
         const text: TextComparison =
            "unknown" in found
               ? { kind: "unknown", reason: found.unknown }
               : !found.columns.has(projection.column)
                 ? {
                      kind: "unknown",
                      reason: `its column ${projection.column} is not in its table's INFORMATION_SCHEMA`,
                   }
                 : named === null || named === undefined
                   ? await found.unnamed()
                   : snowflakeCollationComparison(named);
         type = { ...type, text };
      }
      out.push({
         name: c.name,
         type,
         ...(shape?.code !== undefined ? { code: shape.code } : {}),
      });
   }
   return out;
}

/**
 * Each output column of `sql` as Snowflake types it, on one pooled session
 * of `connection`'s own ({@link withSnowflakeSession}).
 */
export function describeSnowflake(
   connection: Connection,
   sql: string,
   shapes: ReadonlyMap<string, ExtractDescribeColumn>,
   deadline: DescribeDeadline,
): Promise<OriginColumn[]> {
   return withSnowflakeSession(connection, deadline, (session) =>
      describeSnowflakeColumns(session, sql, shapes, deadline),
   );
}
