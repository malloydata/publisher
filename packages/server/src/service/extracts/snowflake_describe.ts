// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query's result columns as Snowflake types them, read at load
 * on one session of the connection's own, with Malloy's session settings
 * (`@malloydata/db-snowflake` sets them on every pooled session, the same
 * settings a `storage=` build's passthrough aligns, run/passthrough/
 * snowflake.ts):
 *
 *  - types: `SELECT * FROM (<sql>) LIMIT 0`, then `DESCRIBE RESULT
 *    '<that statement's query id>'`, which gives each result column's
 *    type as Snowflake writes it (`NUMBER(12,2)`, `TIMESTAMP_NTZ(9)`,
 *    `VARCHAR(16777216) COLLATE 'en-ci'`); Malloy's own types drop the
 *    precision, scale and collation;
 *  - collation: the collation the result's description names for a column
 *    is the verdict. A text column it names none for is byte-wise only when
 *    a canary proves this account's descriptions name a collation where
 *    there is one (`SELECT 'a' COLLATE 'en-ci'` described as `COLLATE
 *    'en-ci'`). Short of that, a plain projection of a base table's column
 *    is read from `INFORMATION_SCHEMA.COLUMNS.COLLATION_NAME`, and any other
 *    text column is unknown, with the reason.
 *
 * Snowflake gives every `NUMBER` a fixed precision and scale, aggregates and
 * arithmetic included (`SUM` of `NUMBER(10,2)` is `NUMBER(38,2)`), so no
 * Snowflake column is `extract-numeric-unconstrained`; `NUMBER(p,s)` is
 * `DECIMAL(p,s)`, and an integer `NUMBER(p,0)` is `BIGINT` to 18 digits and
 * `HUGEINT` past them, so Malloy types it `bigint` as it types the origin. `TIMESTAMP_NTZ` is
 * `TIMESTAMP`; `TIMESTAMP_LTZ` is `TIMESTAMP` too, its UTC wall clock, so
 * Malloy types the copy `timestamp` as it types the origin; `TIMESTAMP_TZ` is
 * `TIMESTAMP WITH TIME ZONE` (Malloy's `timestamptz` either way), the offset
 * not kept (design §7). Each is held to the microsecond at any declared
 * precision: a value with a digit past the microsecond fails the build
 * (`extract-precision-lost`, a build failure, never a load finding) rather
 * than being stored rounded (snowflake_extract_read.ts). `VARIANT`, `OBJECT`, `ARRAY`,
 * `MAP`, `GEOGRAPHY`, `GEOMETRY`, `BINARY`, `TIME`, `DECFLOAT` and `VECTOR`
 * are refused, each with the cast that maps it where one is known.
 *
 * Every statement is bounded by the describe's deadline.
 */

import type { ExtractColumnShape } from "../governance/ir/extract_query_shape";
import type { DescribeDeadline } from "./describe_timeout";
import { DescribeTimeoutError } from "./describe_timeout";
import type {
   OriginColumn,
   OriginCast,
   OriginType,
   TextAxis,
   TextComparison,
} from "./extract_types";
import { snowflakeTablePath } from "./snowflake_table_path";

/** What one statement answered: its rows, keyed as Snowflake names its columns, and its query id. */
export interface SnowflakeStatementResult {
   readonly rows: Record<string, unknown>[];
   readonly queryId: string;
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

/** A type as `DESCRIBE RESULT` writes it, split. */
export interface SnowflakeTypeText {
   /** The type's name, upper-cased: `NUMBER`, `TIMESTAMP_NTZ`, `VARCHAR`. */
   readonly base: string;
   /** Its parenthesized arguments, split at the top level: `["12", "2"]`. */
   readonly args: readonly string[];
   /** The collation it names (`COLLATE 'en-ci'`), when it names one. */
   readonly collation?: string;
}

/** `text` split into its name, arguments and collation; undefined when it does not parse. */
export function parseSnowflakeType(
   text: string,
): SnowflakeTypeText | undefined {
   const m =
      /^\s*([A-Za-z_][A-Za-z0-9_]*(?:\s+[A-Za-z_][A-Za-z0-9_]*)*?)\s*(\(|$|\s+COLLATE\b)/i.exec(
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
   if (rest === "") return { base, args };
   const c = /^COLLATE\s+'((?:[^']|'')*)'\s*$/i.exec(rest);
   if (!c) {
      // Anything else after the type (`NOT NULL`, a comment) is not a
      // collation; a `COLLATE` this cannot read is not lost silently.
      return /COLLATE/i.test(rest) ? undefined : { base, args };
   }
   return { base, args, collation: c[1].replace(/''/g, "'") };
}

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
         axes: ordered,
      };
   }
   if (locale !== undefined) {
      return { kind: "order", collation: `the collation '${raw}'` };
   }
   return { kind: "bytewise" };
}

/** Snowflake's widest NUMBER, and DuckDB's widest DECIMAL. */
const MAX_PRECISION = 38;

/** The text types: Snowflake writes every one as `VARCHAR(n)` in a description. */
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
 * comparison from `strings` (given the collation the description names,
 * when it names one).
 */
export function snowflakeOriginType(
   text: string,
   strings: (collation: string | undefined) => TextComparison,
): OriginType {
   const origin = text.trim();
   const t = parseSnowflakeType(origin);
   if (!t) return { kind: "unmapped", origin, fix: VARCHAR_CAST };
   const base = t.base;
   if (base === "NUMBER" || base === "DECIMAL" || base === "NUMERIC") {
      const p = t.args[0] === undefined ? MAX_PRECISION : Number(t.args[0]);
      const s = t.args[1] === undefined ? 0 : Number(t.args[1]);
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
         text: strings(t.collation),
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
 * and closed on a line of its own by the caller, so a trailing `--` comment
 * ends before the wrapper's `)`. Whatever it holds, it runs as one statement
 * ({@link SnowflakeDescribeSession}).
 */
function bodyOf(sql: string): string {
   return sql.replace(/[\s;]+$/, "");
}

/** The describe's statement for `sql`: the query, wrapped, reading no row. */
export function snowflakeDescribeSql(sql: string): string {
   return `SELECT * FROM (\n${bodyOf(sql)}\n) LIMIT 0`;
}

/** The statement whose description proves a description names a collation. */
export const SNOWFLAKE_COLLATION_CANARY_SQL = `SELECT * FROM (SELECT 'a' COLLATE 'en-ci' AS "c") LIMIT 0`;

/** A Snowflake query id, as the driver reports one. */
const QUERY_ID = /^[0-9A-Za-z-]+$/;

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
 * `sql` run, then `DESCRIBE RESULT '<its query id>'`: the columns of that
 * statement's result, by its own id, never "the last query".
 */
async function describeResult(
   session: SnowflakeDescribeSession,
   deadline: DescribeDeadline,
   what: string,
   sql: string,
): Promise<{ name: string; type: string }[]> {
   // The driver's describe-only path first: compiled, never run. Whether
   // DESCRIBE RESULT answers for a describe-only statement is not proved
   // without an account, so a failure there falls back to running the
   // statement, which reads no row (`LIMIT 0`).
   try {
      return await describeRan(session, deadline, what, sql, true);
   } catch (err) {
      if (err instanceof DescribeTimeoutError) throw err;
      return describeRan(session, deadline, what, sql, false);
   }
}

async function describeRan(
   session: SnowflakeDescribeSession,
   deadline: DescribeDeadline,
   what: string,
   sql: string,
   describeOnly: boolean,
): Promise<{ name: string; type: string }[]> {
   const ran = await run(session, deadline, what, sql, undefined, describeOnly);
   if (!QUERY_ID.test(ran.queryId)) {
      throw new Error(`${what} reported no query id to describe`);
   }
   const described = await run(
      session,
      deadline,
      `DESCRIBE RESULT of ${what}`,
      `DESCRIBE RESULT '${ran.queryId}'`,
   );
   if (described.rows.length === 0) {
      throw new Error(`DESCRIBE RESULT of ${what} returned no columns`);
   }
   return described.rows.map((r) => ({
      name: String(field(r, "name") ?? ""),
      type: String(field(r, "type") ?? ""),
   }));
}

/** Whether this account's result descriptions name a column's collation. */
async function canaryPassed(
   session: SnowflakeDescribeSession,
   deadline: DescribeDeadline,
): Promise<boolean> {
   try {
      const [c] = await describeResult(
         session,
         deadline,
         "the collation canary",
         SNOWFLAKE_COLLATION_CANARY_SQL,
      );
      return (
         parseSnowflakeType(c?.type ?? "")?.collation?.toLowerCase() === "en-ci"
      );
   } catch (err) {
      if (err instanceof DescribeTimeoutError) throw err;
      return false;
   }
}

/** One base table's column collations, by column name; or why they are unknown. */
type TableCollations =
   | { readonly columns: ReadonlyMap<string, string | null> }
   | { readonly unknown: string };

/**
 * The collation of each column of the table `tablePath` names, from its
 * database's `INFORMATION_SCHEMA`, when it is a base table.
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
         c === null || c === undefined ? null : String(c),
      );
   }
   return { columns };
}

/** How strictly each comparison refuses, least first. */
const STRICTNESS: Readonly<Record<TextComparison["kind"], number>> = {
   bytewise: 0,
   order: 1,
   unknown: 2,
   equality: 3,
   unsupported: 4,
};

/**
 * The stricter of two verdicts on one column: the one that refuses more,
 * and for two equality changes, every axis either names.
 */
export function stricterComparison(
   a: TextComparison,
   b: TextComparison,
): TextComparison {
   if (a.kind === "equality" && b.kind === "equality") {
      const axes = [
         ...new Set([...(a.axes ?? []), ...(b.axes ?? [])]),
      ] as TextAxis[];
      return a.reason === b.reason
         ? a
         : { kind: "equality", reason: `${a.reason}; ${b.reason}`, axes };
   }
   return STRICTNESS[b.kind] > STRICTNESS[a.kind] ? b : a;
}

/**
 * Each output column of `sql` (Malloy's compiled SQL for a Snowflake
 * origin) as Snowflake types it, through `session`. `shapes` are the query's
 * IR, by output name. Throws when the query cannot be described, and a
 * {@link DescribeTimeoutError} when the describe outlasts `deadline`.
 *
 * A text column that is a plain projection of a table column is judged by
 * that column's `INFORMATION_SCHEMA` collation, and by the description's
 * when it names one, the stricter of the two: the canary never vouches for
 * it. Any other text column is judged by the collation its description
 * names, else byte-wise only when the canary passes, else unknown.
 */
export async function describeSnowflakeColumns(
   session: SnowflakeDescribeSession,
   sql: string,
   shapes: ReadonlyMap<string, ExtractColumnShape>,
   deadline: DescribeDeadline,
): Promise<OriginColumn[]> {
   const described = await describeResult(
      session,
      deadline,
      "the describe",
      snowflakeDescribeSql(sql),
   );
   const typed = described.map((c) => {
      let isText = false;
      let named: string | undefined;
      const type = snowflakeOriginType(c.type, (collation) => {
         isText = true;
         named = collation;
         return collation !== undefined
            ? snowflakeCollationComparison(collation)
            : { kind: "unknown", reason: "no collation is named" };
      });
      const shape = shapes.get(c.name);
      const projection =
         shape?.projection?.kind === "table" ? shape.projection : undefined;
      return { name: c.name, type, shape, isText, named, projection };
   });
   const canary = typed.some(
      (c) => c.isText && c.named === undefined && !c.projection,
   )
      ? await canaryPassed(session, deadline)
      : false;
   const tables = new Map<string, Promise<TableCollations>>();
   const out: OriginColumn[] = [];
   for (const c of typed) {
      let type = c.type;
      if (c.isText && type.kind === "scalar") {
         let text: TextComparison;
         if (c.projection) {
            const projection = c.projection;
            let read = tables.get(projection.tablePath);
            if (!read) {
               read = tableCollations(session, deadline, projection.tablePath);
               tables.set(projection.tablePath, read);
            }
            const found = await read;
            const fromCatalog: TextComparison =
               "unknown" in found
                  ? { kind: "unknown", reason: found.unknown }
                  : !found.columns.has(projection.column)
                    ? {
                         kind: "unknown",
                         reason: `its column ${projection.column} is not in its table's INFORMATION_SCHEMA`,
                      }
                    : snowflakeCollationComparison(
                         found.columns.get(projection.column),
                      );
            text =
               c.named !== undefined
                  ? stricterComparison(
                       snowflakeCollationComparison(c.named),
                       fromCatalog,
                    )
                  : fromCatalog;
         } else if (c.named !== undefined) {
            text = snowflakeCollationComparison(c.named);
         } else if (canary) {
            text = { kind: "bytewise" };
         } else {
            text = {
               kind: "unknown",
               reason:
                  "this account's result descriptions are not proved to name a collation, and the column is not a plain projection of a table column",
            };
         }
         type = { ...type, text };
      }
      out.push({
         name: c.name,
         type,
         ...(c.shape?.code !== undefined ? { code: c.shape.code } : {}),
      });
   }
   return out;
}
