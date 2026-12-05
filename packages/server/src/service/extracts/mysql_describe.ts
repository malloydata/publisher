// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query's result columns as MySQL types them, read at load with
 * the query never executed: the caller's SQL reaches MySQL only as one
 * `COM_STMT_PREPARE` on a session of the describe's own, opened with
 * `multipleStatements: false`, inside a `READ ONLY` transaction that is
 * rolled back. A prepared statement holds exactly one statement, so text
 * that smuggles a second after a `;` fails to prepare; the statement is
 * closed unexecuted. (Malloy's own MySQL connection opens with
 * `multipleStatements: true`, so its session is never used.)
 *
 * The prepare's column definitions carry each column's protocol type, its
 * flags (unsigned, binary, enum, set), its length and decimals (a DECIMAL's
 * precision and scale), and the id of the collation its text compares by
 * (with `character_set_results` unset; set, it names that character set's
 * default collation instead), a computed column's included.
 * A column that projects a table column also names that column
 * (`schema.orgTable.orgName`), whose declared type is read from
 * `information_schema.COLUMNS` for its name in findings.
 *
 * How text compares, from its collation (`information_schema.COLLATIONS`):
 * `binary` and a NO PAD `_bin` collation of a UTF-8 character set compare
 * bytewise; a PAD SPACE collation ignores trailing spaces, and a `_ci` or
 * `_ai` one case or accents, so equality changes; any other (`_as_cs`, a
 * `_bin` of another character set) keeps equality and orders otherwise. An
 * ENUM orders by its declared order.
 */

import type { Connection } from "@malloydata/malloy";
import type { ExtractDescribeColumn } from "../governance/ir/extract_query_shape";
import type { DescribeDeadline } from "./describe_timeout";
import {
   type CastFamily,
   decimalType,
   DUCKDB_MAX_PRECISION,
   notOneSelect,
   type OriginCast,
   type OriginColumn,
   originColumn,
   type OriginType,
   type TextComparison,
   textCastFix,
} from "./extract_types";

/** A result column as a prepare describes it (mysql2's `FieldPacket`). */
export interface MysqlField {
   readonly name: string;
   readonly columnType: number;
   readonly flags: number;
   readonly columnLength: number;
   readonly decimals: number;
   /** The collation id its text compares by; 63 (`binary`) for bytes and non-text. */
   readonly characterSet: number;
   readonly schema?: string;
   readonly orgTable?: string;
   readonly orgName?: string;
}

/** The part of a MySQL session the describe uses. */
export interface MysqlDescribeSession {
   /** Run one statement of the describe's own, `values` bound to its `?`s. */
   query(
      sql: string,
      values?: readonly unknown[],
   ): Promise<Record<string, unknown>[]>;
   /** Prepare `sql`, read its result columns, and close it unexecuted. */
   describe(sql: string): Promise<readonly MysqlField[]>;
}

/** The protocol's column types (`enum_field_types`). */
const T = {
   DECIMAL: 0,
   TINY: 1,
   SHORT: 2,
   LONG: 3,
   FLOAT: 4,
   DOUBLE: 5,
   NULL: 6,
   TIMESTAMP: 7,
   LONGLONG: 8,
   INT24: 9,
   DATE: 10,
   TIME: 11,
   DATETIME: 12,
   YEAR: 13,
   NEWDATE: 14,
   VARCHAR: 15,
   BIT: 16,
   JSON: 245,
   NEWDECIMAL: 246,
   ENUM: 247,
   SET: 248,
   TINY_BLOB: 249,
   MEDIUM_BLOB: 250,
   LONG_BLOB: 251,
   BLOB: 252,
   VAR_STRING: 253,
   STRING: 254,
   GEOMETRY: 255,
} as const;

/** The column flags the describe reads. */
const UNSIGNED_FLAG = 32;
const ENUM_FLAG = 256;
const SET_FLAG = 2048;

/** The `binary` collation: bytes, and every column that is not text. */
const BINARY_COLLATION = 63;

/** The integer types, by protocol type: their name, and DuckDB's signed and unsigned type. */
const INTEGERS: Readonly<
   Record<number, { name: string; signed: string; unsigned: string }>
> = {
   [T.TINY]: { name: "tinyint", signed: "TINYINT", unsigned: "UTINYINT" },
   [T.SHORT]: { name: "smallint", signed: "SMALLINT", unsigned: "USMALLINT" },
   [T.INT24]: { name: "mediumint", signed: "INTEGER", unsigned: "UINTEGER" },
   [T.LONG]: { name: "int", signed: "INTEGER", unsigned: "UINTEGER" },
   [T.LONGLONG]: { name: "bigint", signed: "BIGINT", unsigned: "UBIGINT" },
};

/** The fix that keeps a value as MySQL's text of it (`CAST(x AS CHAR)`). */
const TEXT_CAST = textCastFix(
   "CHAR",
   "the extract holds the value's text, not the original type: a reader cannot compare or aggregate it as the original type",
);

/**
 * The type of every cast this describe writes in a fix (`::"<type>"`), by
 * what it does to the value; `p` and `s` stand for a precision and scale.
 * MySQL's CAST takes neither `text` nor `numeric`.
 */
export const MYSQL_CAST_TYPES: Readonly<Record<string, CastFamily>> = {
   CHAR: "text",
   "DECIMAL(p,s)": "numeric",
};

/** A collation, as `information_schema.COLLATIONS` describes it. */
export interface MysqlCollation {
   readonly name: string;
   readonly charset: string;
   /** `PAD SPACE` or `NO PAD`. */
   readonly pad: string;
}

/** The character sets whose bytes order as their code points do. */
const UTF8_CHARSETS = new Set(["utf8mb4", "utf8mb3", "utf8", "ascii"]);

/** How text under `collation` compares, as a bytewise copy changes it. */
export function mysqlComparison(
   collation: MysqlCollation | undefined,
): TextComparison {
   if (collation === undefined) {
      return {
         kind: "unknown",
         reason: "MySQL named a collation the server does not list",
      };
   }
   const { name } = collation;
   if (name === "binary") return { kind: "bytewise" };
   const ignores = [
      ...(/_ci$/.test(name) ? ["case"] : []),
      ...(/_ai_/.test(name) || legacyAccentInsensitive(name)
         ? ["accents"]
         : []),
      ...(collation.pad.toUpperCase() === "PAD SPACE"
         ? ["trailing spaces"]
         : []),
   ];
   if (ignores.length > 0) {
      return {
         kind: "equality",
         reason: `compares under the collation ${name}, which ignores ${ignores.join(" and ")}`,
      };
   }
   if (name.endsWith("_bin") && UTF8_CHARSETS.has(collation.charset)) {
      return { kind: "bytewise" };
   }
   return { kind: "order", collation: name };
}

/**
 * Whether a `_ci` collation predating the `_ai`/`_as` names also ignores
 * accents: every one of them but `utf8mb4_0900_as_ci`, which says so.
 */
function legacyAccentInsensitive(name: string): boolean {
   return /_ci$/.test(name) && !/_a[is]_ci$/.test(name);
}

/** A DECIMAL's precision, from its length and scale as the protocol reports them. */
function decimalPrecision(f: MysqlField): number {
   const unsigned = (f.flags & UNSIGNED_FLAG) !== 0;
   return f.columnLength - (f.decimals > 0 ? 1 : 0) - (unsigned ? 0 : 1);
}

/**
 * The cast that holds a DECIMAL wider than DuckDB's 38 digits: one that
 * keeps its integer digits and rounds its scale, or its text when even the
 * integer part does not fit (MySQL's CAST clamps a value past its precision
 * rather than fail).
 */
function wideDecimalCast(p: number, s: number): OriginCast {
   const integer = p - s;
   if (integer > DUCKDB_MAX_PRECISION) return TEXT_CAST;
   const scale = Math.min(s, DUCKDB_MAX_PRECISION - integer);
   return {
      cast: `::"DECIMAL(${DUCKDB_MAX_PRECISION},${scale})"`,
      changesValues: scale < s,
      note: "the extract holds the value at the cast's precision and scale: digits past the scale are rounded at the origin",
   };
}

/** The origin's name for a column's type, from its table's declaration or the protocol. */
function typeName(f: MysqlField, declared: string | undefined): string {
   if (declared !== undefined) return declared;
   const unsigned = (f.flags & UNSIGNED_FLAG) !== 0 ? " unsigned" : "";
   const integer = INTEGERS[f.columnType];
   if (integer) return `${integer.name}${unsigned}`;
   switch (f.columnType) {
      case T.DECIMAL:
      case T.NEWDECIMAL:
         return `decimal(${decimalPrecision(f)},${f.decimals})${unsigned}`;
      case T.FLOAT:
         return "float";
      case T.DOUBLE:
         return "double";
      case T.TIMESTAMP:
         return "timestamp";
      case T.DATE:
      case T.NEWDATE:
         return "date";
      case T.TIME:
         return "time";
      case T.DATETIME:
         return "datetime";
      case T.YEAR:
         return "year";
      case T.BIT:
         return `bit(${f.columnLength})`;
      case T.JSON:
         return "json";
      case T.GEOMETRY:
         return "geometry";
      case T.NULL:
         return "null";
      default:
         if ((f.flags & ENUM_FLAG) !== 0) return "enum";
         if ((f.flags & SET_FLAG) !== 0) return "set";
         return f.characterSet === BINARY_COLLATION ? "varbinary" : "varchar";
   }
}

/**
 * `f` as an {@link OriginType}: `declared` its table column's type when it
 * projects one, `collation` its text's.
 */
export function mysqlOriginType(
   f: MysqlField,
   declared: string | undefined,
   collation: MysqlCollation | undefined,
): OriginType {
   const origin = typeName(f, declared);
   const scalar = (duckdb: string): OriginType => ({
      kind: "scalar",
      origin,
      duckdb,
   });
   const unmapped = (fix?: OriginCast): OriginType => ({
      kind: "unmapped",
      origin,
      ...(fix ? { fix } : {}),
   });
   const integer = INTEGERS[f.columnType];
   if (integer) {
      return scalar(
         (f.flags & UNSIGNED_FLAG) !== 0 ? integer.unsigned : integer.signed,
      );
   }
   switch (f.columnType) {
      case T.DECIMAL:
      case T.NEWDECIMAL: {
         const p = decimalPrecision(f);
         const duckdb = decimalType(p, f.decimals);
         return duckdb
            ? scalar(duckdb)
            : unmapped(wideDecimalCast(p, f.decimals));
      }
      case T.FLOAT:
         return scalar("FLOAT");
      case T.DOUBLE:
         return scalar("DOUBLE");
      // Read in UTC: the build's session and this one are pinned to it.
      case T.TIMESTAMP:
      case T.DATETIME:
         return scalar("TIMESTAMP");
      case T.DATE:
      case T.NEWDATE:
         return scalar("DATE");
      case T.YEAR:
         return scalar("INTEGER");
      // MySQL's TIME spans -838:59:59 to 838:59:59; DuckDB's a day.
      case T.TIME:
         return unmapped(TEXT_CAST);
      case T.BIT:
         return f.columnLength === 1 ? scalar("BOOLEAN") : unmapped();
      case T.JSON:
         return unmapped(TEXT_CAST);
      case T.GEOMETRY:
      case T.NULL:
         return unmapped();
      default:
         break;
   }
   if (f.characterSet === BINARY_COLLATION) return scalar("BLOB");
   const compared = mysqlComparison(collation);
   const text: TextComparison =
      compared.kind === "bytewise" && (f.flags & ENUM_FLAG) !== 0
         ? { kind: "order", collation: "its ENUM's declared order" }
         : compared;
   return { kind: "scalar", origin, duckdb: "VARCHAR", text };
}

/** The binary flag: a `_bin` collation's text carries it, as bytes do. */
const BINARY_FLAG = 128;

/** The protocol types text arrives as. */
const TEXT_TYPES: ReadonlySet<number> = new Set([
   T.VARCHAR,
   T.VAR_STRING,
   T.STRING,
   T.TINY_BLOB,
   T.MEDIUM_BLOB,
   T.LONG_BLOB,
   T.BLOB,
]);

/**
 * How a build reads column `f`, written `column` (quoted), so DuckDB's
 * `mysql` extension stores the type {@link mysqlOriginType} describes:
 *
 * - text under a `_bin` collation carries the binary flag, which the
 *   extension reads as a BLOB: converted to utf8mb4 for transport, so it
 *   arrives as VARCHAR, its characters unchanged;
 * - the extension types a DECIMAL two digits narrower than its length,
 *   which is one digit short for a scale of 0 and for an unsigned one: cast
 *   to the signed DECIMAL whose length the extension reads as the column's
 *   own precision and scale.
 *
 * Anything else is read as it is.
 */
export function mysqlReadExpression(f: MysqlField, column: string): string {
   const text =
      f.characterSet !== BINARY_COLLATION &&
      (f.flags & BINARY_FLAG) !== 0 &&
      TEXT_TYPES.has(f.columnType);
   if (text) return `CONVERT(${column} USING utf8mb4)`;
   if (f.columnType === T.DECIMAL || f.columnType === T.NEWDECIMAL) {
      const p = decimalPrecision(f);
      const unsigned = (f.flags & UNSIGNED_FLAG) !== 0;
      if (decimalType(p, f.decimals) && (f.decimals === 0 || unsigned)) {
         const widened = f.decimals === 0 ? p + 1 : p;
         return `CAST(${column} AS DECIMAL(${widened},${f.decimals}))`;
      }
   }
   return column;
}

/**
 * Whether column `f` may hold MySQL's zero date (`0000-00-00`), which
 * DuckDB's `mysql` extension reads as NULL: a DATE, DATETIME or TIMESTAMP.
 */
export function mysqlMayHoldZeroDate(f: MysqlField): boolean {
   return (
      f.columnType === T.DATE ||
      f.columnType === T.NEWDATE ||
      f.columnType === T.DATETIME ||
      f.columnType === T.TIMESTAMP
   );
}

/**
 * Each output column of `sql` (Malloy's compiled SQL for a MySQL origin) as
 * MySQL types it, on a session of the describe's own (see the module
 * comment). `shapes` are the query's IR, by output name.
 */
export function describeMysqlColumns(
   connection: Connection,
   sql: string,
   shapes: ReadonlyMap<string, ExtractDescribeColumn>,
   deadline: DescribeDeadline,
): Promise<OriginColumn[]> {
   const config = (connection as unknown as { config?: MysqlConfig }).config;
   return withMysqlSession(config, deadline, (session) =>
      describeOnSession(session, sql, shapes, deadline),
   );
}

/**
 * The result columns of `sql`, prepared on `session` and never run: the
 * session pinned to UTC, its column definitions naming each column's own
 * collation, lock waits bounded by `deadline`, in a `READ ONLY` transaction
 * rolled back after `read` (further reads on the session) returns. SQL that
 * is not one statement with a result is refused as not one SELECT.
 */
export async function withPreparedFields<T>(
   session: MysqlDescribeSession,
   sql: string,
   deadline: DescribeDeadline,
   read: (fields: readonly MysqlField[]) => Promise<T>,
): Promise<T> {
   // A metadata lock the prepare waits on ends within the budget.
   const seconds = Math.max(1, Math.ceil(deadline.left("the describe") / 1000));
   await session.query("SET SESSION time_zone = '+00:00'");
   // Unset, so each column definition names the collation the column
   // compares by; otherwise it names the result character set's default.
   await session.query("SET SESSION character_set_results = NULL");
   await session.query(`SET SESSION lock_wait_timeout = ${seconds}`);
   await session.query("START TRANSACTION READ ONLY");
   try {
      let fields: readonly MysqlField[];
      try {
         fields = await session.describe(sql);
      } catch (err) {
         // ER_PARSE_ERROR: a second statement, or none MySQL can prepare.
         if ((err as { errno?: unknown }).errno === 1064) {
            throw notOneSelect(
               err instanceof Error ? err.message : String(err),
            );
         }
         throw err;
      }
      if (fields.length === 0) {
         throw notOneSelect("MySQL prepares it with no result columns");
      }
      return await read(fields);
   } finally {
      await session.query("ROLLBACK").catch(() => undefined);
   }
}

/** {@link describeMysqlColumns} on an open `session`. */
export function describeOnSession(
   session: MysqlDescribeSession,
   sql: string,
   shapes: ReadonlyMap<string, ExtractDescribeColumn>,
   deadline: DescribeDeadline,
): Promise<OriginColumn[]> {
   return withPreparedFields(session, sql, deadline, async (fields) => {
      const collations = await readCollations(
         session,
         fields.map((f) => f.characterSet),
      );
      const declared = await readDeclaredTypes(session, fields);
      return fields.map((f) =>
         originColumn(
            f.name,
            mysqlOriginType(
               f,
               declared.get(columnKey(f)),
               collations.get(f.characterSet),
            ),
            shapes.get(f.name),
         ),
      );
   });
}

/** The collations of `ids`, by id. */
async function readCollations(
   session: MysqlDescribeSession,
   ids: readonly number[],
): Promise<Map<number, MysqlCollation>> {
   const wanted = [...new Set(ids)];
   const rows = await session.query(
      `SELECT ID AS id, COLLATION_NAME AS name, CHARACTER_SET_NAME AS charset, PAD_ATTRIBUTE AS pad FROM information_schema.COLLATIONS WHERE ID IN (${wanted.map(() => "?").join(", ")})`,
      wanted,
   );
   return new Map(
      rows.map((r) => [
         Number(r.id),
         {
            name: String(r.name),
            charset: String(r.charset),
            pad: String(r.pad),
         },
      ]),
   );
}

/** A projected column's `schema.table.column` key, or undefined for a computed one. */
function columnKey(f: MysqlField): string | undefined {
   return f.schema && f.orgTable && f.orgName
      ? JSON.stringify([f.schema, f.orgTable, f.orgName])
      : undefined;
}

/** Each projected column's declared type (`COLUMN_TYPE`), by {@link columnKey}. */
async function readDeclaredTypes(
   session: MysqlDescribeSession,
   fields: readonly MysqlField[],
): Promise<Map<string | undefined, string>> {
   const projected = fields.filter((f) => columnKey(f) !== undefined);
   if (projected.length === 0) return new Map();
   const rows = await session.query(
      `SELECT TABLE_SCHEMA AS s, TABLE_NAME AS t, COLUMN_NAME AS c, COLUMN_TYPE AS type FROM information_schema.COLUMNS WHERE ${projected.map(() => "(TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?)").join(" OR ")}`,
      projected.flatMap((f) => [f.schema, f.orgTable, f.orgName]),
   );
   return new Map(
      rows.map((r) => [
         JSON.stringify([String(r.s), String(r.t), String(r.c)]),
         String(r.type).toLowerCase(),
      ]),
   );
}

/**
 * Where a MySQL session connects, as Malloy's MySQL connection
 * (`@malloydata/db-mysql`) and a `mysql` connection's configuration name it.
 */
export interface MysqlConfig {
   host?: string;
   port?: number;
   user?: string;
   password?: string;
   database?: string;
}

/**
 * A MySQL session of the describe's own on `config`, one statement per call
 * (`multipleStatements: false`), every step within `deadline`. A session the
 * describe gave up on is destroyed, ending what it was running.
 */
export async function withMysqlSession<T>(
   config: MysqlConfig | undefined,
   deadline: DescribeDeadline,
   run: (session: MysqlDescribeSession) => Promise<T>,
): Promise<T> {
   if (!config?.host) {
      throw new Error("the connection holds no MySQL configuration");
   }
   const mysql = await import("mysql2/promise");
   const opening = mysql.createConnection({
      host: config.host,
      port: config.port ?? 3306,
      user: config.user,
      password: config.password,
      database: config.database,
      multipleStatements: false,
      connectTimeout: Math.max(1, Math.ceil(deadline.left("the connection"))),
   });
   let conn: Awaited<typeof opening>;
   try {
      conn = await deadline.bound("the connection", opening);
   } catch (err) {
      opening.then(
         (c) => c.destroy(),
         () => undefined,
      );
      throw err;
   }
   const session: MysqlDescribeSession = {
      query: async (sql, values) => {
         const [rows] = await conn.query(sql, values as unknown[] | undefined);
         return rows as Record<string, unknown>[];
      },
      describe: async (sql) => {
         const statement = await conn.prepare(sql);
         try {
            return (
               statement as unknown as { statement: { columns: MysqlField[] } }
            ).statement.columns;
         } finally {
            await statement.close();
         }
      },
   };
   try {
      return await deadline.bound("the describe", run(session));
   } finally {
      conn.destroy();
   }
}
