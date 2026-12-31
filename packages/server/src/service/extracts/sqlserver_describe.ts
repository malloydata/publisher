// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query's result columns as SQL Server types them, read at load
 * by `sp_describe_first_result_set`, which only analyzes the batch it is
 * given: nothing of the caller's text runs. The caller's SQL travels as the
 * procedure's `@tsql` argument, a Unicode string literal, on the
 * connection's own pooled session with Malloy's session settings
 * (`@malloydata/db-sqlserver` sends them ahead of every batch).
 *
 * Each result column comes back with its system type (`decimal(12,2)`,
 * `datetime2(7)`; an alias type as its base type) and, for text, its
 * collation, which SQL Server derives statically for every column, computed
 * ones included, so no text column reads as unknown.
 *
 * Types map so Malloy types the copy as it types the origin: `bit`,
 * `tinyint`, `smallint` and `int` are `INTEGER` (SQL Server has no boolean
 * values, and Malloy reads a `bit` as a number); `bigint` is `BIGINT`;
 * `decimal(p,s)` is `DECIMAL(p,s)`, and `decimal(p,0)` `BIGINT`, a value past
 * the signed 64-bit range failing the build (`extract-precision-lost`); `money` and `smallmoney` are `DECIMAL(19,4)` and
 * `DECIMAL(10,4)`, their exact fixed scale; `float` is `DOUBLE` and `real`
 * `FLOAT`. `date` is `DATE`; `smalldatetime` and `datetime2` are
 * `TIMESTAMP`, `datetimeoffset` `TIMESTAMP WITH TIME ZONE`, the offset not
 * kept. A `datetime` counts 1/300-second ticks, which no microsecond
 * timestamp holds: it is refused with a cast to `datetime2(3)`. A `datetime2` or `datetimeoffset` declares 100-nanosecond precision
 * by default, where DuckDB holds microseconds: the type maps, and a value
 * with a digit past the microsecond fails the build
 * (`extract-precision-lost`). Text of every kind is `VARCHAR`, the driver
 * having decoded a `varchar`'s code page. `uniqueidentifier`, `time`, `xml`,
 * `sql_variant` and `hierarchyid` are refused with a cast to
 * `nvarchar(max)`; binary types and the spatial types are refused with no
 * fix, since no Malloy cast spells their conversion.
 *
 * No SQL Server collation compares as the copy does: every one ignores
 * trailing spaces in a comparison (`N'a' = N'a '`), a `_BIN2` collation
 * included, and the rest are case-, accent-, kana- or width-insensitive as
 * their names say. So every text column compares differently for equality,
 * and is declared `#(column) compare="exact"` (or the rewrite infers it).
 */

import type { Connection } from "@malloydata/malloy";
import type { ExtractDescribeColumn } from "../model/ir/extract_query_shape";
import type { DescribeDeadline } from "./describe_timeout";
import {
   type CastFamily,
   decimalType,
   type OriginCast,
   type OriginColumn,
   originColumn,
   type OriginType,
   type TextComparison,
   textCastFix,
} from "./extract_types";
import { sqlStringConstant } from "../core/quoting";

/** One row of `sp_describe_first_result_set`: the columns this reads. */
export interface SqlServerDescribedRow {
   readonly name: string | null;
   readonly system_type_name: string | null;
   readonly collation_name: string | null;
   readonly error_number?: number | null;
   readonly error_message?: string | null;
}

/**
 * `value` as a T-SQL Unicode string constant, `N'…'`: an `EXEC` argument
 * takes a constant, not the expression a line break makes of a SQL Server
 * string ({@link sqlStringConstant}).
 */
function sqlserverUnicodeLiteral(value: string): string {
   return sqlStringConstant(value, "sqlserver");
}

/**
 * The batch that describes `sql`: `sp_describe_first_result_set` with `sql`
 * as its `@tsql` literal, so the caller's text is analyzed, never run.
 */
export function sqlserverDescribeBatch(sql: string): string {
   return `EXEC sys.sp_describe_first_result_set @tsql = ${sqlserverUnicodeLiteral(sql)}, @params = NULL, @browse_information_mode = 0`;
}

/** The one cast a SQL Server fix writes. */
const TEXT_CAST_TYPE = "nvarchar(max)";

/** The type of every cast a SQL Server fix writes, by what it does to the value. */
export const SQLSERVER_CAST_TYPES: Readonly<Record<string, CastFamily>> = {
   [TEXT_CAST_TYPE]: "text",
   "datetime2(3)": "timestamp",
};

/**
 * A `datetime`'s fix: it counts 1/300-second ticks (`.003` is 3.333 ms),
 * which no microsecond timestamp holds, so it is cast to `datetime2(3)`.
 */
const DATETIME_CAST: OriginCast = {
   cast: '::"datetime2(3)"',
   changesValues: true,
   note: "the extract holds each value at the millisecond, as SQL Server rounds a datetime's 1/300-second ticks when it converts one (.0033333 to .003)",
};

/** The integer types: Malloy reads each as an integer. */
const INTEGERS: Readonly<Record<string, string>> = {
   bit: "INTEGER",
   tinyint: "INTEGER",
   smallint: "INTEGER",
   int: "INTEGER",
   bigint: "BIGINT",
};

/** The other types held exactly, as DuckDB types them. */
const EXACT: Readonly<Record<string, string>> = {
   money: "DECIMAL(19,4)",
   smallmoney: "DECIMAL(10,4)",
   float: "DOUBLE",
   real: "FLOAT",
   date: "DATE",
   smalldatetime: "TIMESTAMP",
   datetime2: "TIMESTAMP",
   datetimeoffset: "TIMESTAMP WITH TIME ZONE",
};

/** The text types. */
const TEXT = new Set(["char", "varchar", "nchar", "nvarchar", "text", "ntext"]);

/** The types refused with a cast to text, each with what the cast keeps. */
const TEXT_CASTS: Readonly<Record<string, string>> = {
   uniqueidentifier:
      "the extract holds the GUID as its text, upper-case, compared and ordered as text rather than as SQL Server orders a uniqueidentifier",
   time: "the extract holds the time of day as text, to the 100 nanoseconds",
   xml: "the extract holds the document as its text",
   sql_variant: "the extract holds each value's text, not its type",
   hierarchyid: "the extract holds the node's path as text (/1/2/)",
};

/** The types refused with no fix: no Malloy cast spells their conversion. */
const NO_FIX = new Set([
   "binary",
   "varbinary",
   "image",
   "timestamp",
   "rowversion",
   "geography",
   "geometry",
]);

/** `text` (`decimal(12, 2)`) as its lower-cased name and numeric arguments. */
function parseSqlServerType(
   text: string,
): { base: string; args: string[] } | undefined {
   const m = /^\s*([a-z_][a-z0-9_]*)\s*(?:\(\s*([^)]*)\))?\s*$/i.exec(text);
   if (!m) return undefined;
   return {
      base: m[1].toLowerCase(),
      args: m[2] === undefined ? [] : m[2].split(",").map((a) => a.trim()),
   };
}

/**
 * The equality rules SQL Server collation `name` keeps that a byte-wise copy
 * does not, in the words a finding names them by.
 *
 * Every collation ignores trailing spaces. A `_BIN` or `_BIN2` collation
 * compares code points otherwise; any other is case- and accent-insensitive
 * unless it says `CS` and `AS`, kana-insensitive unless `KS`, width-
 * insensitive unless `WS`, and, for a version-140 collation, insensitive to
 * variation selectors unless `VSS`. Undefined for a name this does not read.
 */
function sqlserverCollationAxes(name: string): string[] | undefined {
   const tokens = name.toUpperCase().split("_");
   if (tokens.length < 2 || tokens.some((t) => t === "")) return undefined;
   const has = (t: string) => tokens.includes(t);
   const pad = "ignoring trailing spaces";
   if (has("BIN") || has("BIN2")) return [pad];
   const ci = has("CI");
   const ai = has("AI");
   if (!ci && !has("CS")) return undefined;
   if (!ai && !has("AS")) return undefined;
   const axes: string[] = [];
   if (ci) axes.push("case-insensitive");
   if (ai) axes.push("accent-insensitive");
   if (!has("KS")) axes.push("kana-insensitive");
   if (!has("WS")) axes.push("width-insensitive");
   if (has("140") && !has("VSS")) {
      axes.push("insensitive to variation selectors");
   }
   axes.push(pad);
   return axes;
}

/** How text under collation `name` compares, as a byte-wise copy changes it. */
export function sqlserverCollationComparison(
   name: string | null | undefined,
): TextComparison {
   const raw = (name ?? "").trim();
   if (raw === "") {
      return {
         kind: "unknown",
         reason: "SQL Server described no collation for it",
      };
   }
   const axes = sqlserverCollationAxes(raw);
   if (axes === undefined) {
      return {
         kind: "unknown",
         reason: `its collation '${raw}' is not one this describe reads`,
      };
   }
   return {
      kind: "equality",
      reason: `compares under the collation '${raw}' (${axes.join(", ")})`,
   };
}

/** `row`'s column as an {@link OriginType}. */
function sqlserverOriginType(row: SqlServerDescribedRow): OriginType {
   const origin = (row.system_type_name ?? "").trim();
   const t = parseSqlServerType(origin);
   if (t === undefined) {
      return { kind: "unmapped", origin, fix: textCastFix(TEXT_CAST_TYPE) };
   }
   const { base, args } = t;
   if (base === "decimal" || base === "numeric") {
      const p = Number(args[0]);
      const s = Number(args[1]);
      // An integer is BIGINT, as Malloy reads it. Past 18 digits the build
      // checks each value fits (sqlserver_origin_read.ts): a DECIMAL(p,0)
      // would hold it, but Malloy reads that as a float, and HUGEINT
      // DuckLake writes as a double.
      if (args.length === 2 && s === 0 && Number.isInteger(p)) {
         if (p >= 1 && p <= 38) {
            return { kind: "scalar", origin, duckdb: "BIGINT" };
         }
      }
      const duckdb = args.length === 2 ? decimalType(p, s) : undefined;
      return duckdb === undefined
         ? {
              kind: "unmapped",
              origin: `${origin}, its precision and scale not read`,
           }
         : { kind: "scalar", origin, duckdb };
   }
   const integer = INTEGERS[base];
   if (integer !== undefined) {
      return { kind: "scalar", origin, duckdb: integer };
   }
   const exact = EXACT[base];
   if (exact !== undefined) return { kind: "scalar", origin, duckdb: exact };
   if (TEXT.has(base)) {
      return {
         kind: "scalar",
         origin,
         duckdb: "VARCHAR",
         text: sqlserverCollationComparison(row.collation_name),
      };
   }
   const note = TEXT_CASTS[base];
   if (note !== undefined) {
      return {
         kind: "unmapped",
         origin,
         fix: textCastFix(TEXT_CAST_TYPE, note),
      };
   }
   if (base === "datetime") {
      return { kind: "unmapped", origin, fix: DATETIME_CAST };
   }
   if (NO_FIX.has(base)) return { kind: "unmapped", origin };
   return { kind: "unmapped", origin, fix: textCastFix(TEXT_CAST_TYPE) };
}

/** A statement with output columns that have no name, such as `COUNT(*)` with no `AS`. */
export class UnnamedColumnsError extends Error {
   constructor(
      /** Those that have one. */
      readonly named: readonly OriginColumn[],
      /** Where the others stand, from 1. */
      readonly positions: readonly number[],
   ) {
      super("SQL Server described a result column with no name");
   }
}

/**
 * The described rows as origin columns, `shapes` by output name. Throws on a
 * row the procedure reports an error in, and on a column with no name
 * ({@link UnnamedColumnsError}).
 */
function sqlserverOriginColumns(
   rows: readonly SqlServerDescribedRow[],
   shapes: ReadonlyMap<string, ExtractDescribeColumn>,
): OriginColumn[] {
   const failed = rows.find(
      (r) => r.error_message !== null && r.error_message !== undefined,
   );
   if (failed) {
      throw new Error(
         `SQL Server could not describe the query (${String(failed.error_number)}): ${failed.error_message}`,
      );
   }
   if (rows.length === 0) {
      throw new Error("SQL Server described no result set for the query");
   }
   const unnamed: number[] = [];
   const named = rows.flatMap((row, i) => {
      if (row.name === null || row.name === "") {
         unnamed.push(i + 1);
         return [];
      }
      const shape = shapes.get(row.name);
      return [originColumn(row.name, sqlserverOriginType(row), shape)];
   });
   if (unnamed.length > 0) throw new UnnamedColumnsError(named, unnamed);
   return named;
}

/**
 * Each output column of `sql` as SQL Server types it, within `deadline`;
 * at the deadline the request is cancelled. Throws when the origin cannot
 * describe it.
 */
export async function describeSqlServerColumns(
   connection: Connection,
   sql: string,
   shapes: ReadonlyMap<string, ExtractDescribeColumn>,
   deadline: DescribeDeadline,
): Promise<OriginColumn[]> {
   if (!connection.canStream()) {
      throw new Error(`${connection.name} cannot stream a describe`);
   }
   const abort = new AbortController();
   const read = async () => {
      const rows: SqlServerDescribedRow[] = [];
      const stream = connection.runSQLStream(sqlserverDescribeBatch(sql), {
         abortSignal: abort.signal,
      });
      for await (const row of stream) {
         rows.push(row as unknown as SqlServerDescribedRow);
      }
      return rows;
   };
   deadline.left("SQL Server's describe");
   let rows: SqlServerDescribedRow[];
   try {
      rows = await deadline.bound("SQL Server's describe", read());
   } finally {
      abort.abort();
   }
   return sqlserverOriginColumns(rows, shapes);
}
