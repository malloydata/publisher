// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How an extract's build reads a Snowflake origin's rows into DuckDB
 * exactly, as pure SQL text and checks (design §7, "The build read path":
 * DuckDB's `snowflake` extension, as a `storage=` build reads today,
 * run/passthrough/snowflake.ts, on a session aligned with Malloy's live
 * settings by that module's `tagSnowflakeSession`).
 *
 * The passthrough's own conversion is not trusted to be exact; each column
 * is checked, and the build fails rather than store a rounded value:
 *
 *  - **What arrives.** Before reading rows, the build describes the
 *    passthrough (`DESCRIBE SELECT * FROM snowflake_query(…)`, a `LIMIT 0`)
 *    and {@link arrivedTypeProblems} compares each column with the type the
 *    origin's describe chose. A `NUMBER(p,s)` must arrive as a DECIMAL of
 *    the same scale or, at scale 0, an integer; a NUMBER read as a DOUBLE
 *    (the passthrough's lossy mode) refuses the build. A timestamp must
 *    arrive at microsecond precision or finer, and with a zone exactly when
 *    the origin's type has one.
 *  - **Sub-microsecond digits.** Snowflake declares nanoseconds by default
 *    (`TIMESTAMP_NTZ(9)`), where DuckDB holds microseconds. The read adds
 *    one boolean per such column, computed at the origin
 *    (`MOD(DATE_PART(NANOSECOND, ts), 1000) <> 0`), and the build stages the
 *    rows, runs {@link subMicrosecondCheckSql} over the stage, and fails
 *    naming each column that holds such a value
 *    ({@link subMicrosecondProblems}) before it writes the generation.
 *  - **The cast.** {@link SnowflakeExtractRead.select} casts each column to
 *    its described DuckDB type and leaves the check columns out. Every cast
 *    it makes is exact once the two checks above pass.
 *
 * A `TIMESTAMP_TZ`'s offset is not kept (design §7): the copy holds the
 * instant.
 */

import { parseSnowflakeType } from "./snowflake_describe";

/** One output column of a Snowflake extract, as its describe chose to store it. */
export interface SnowflakeReadColumn {
   readonly name: string;
   /** The origin's type, as `DESCRIBE RESULT` wrote it (`TIMESTAMP_NTZ(9)`). */
   readonly originType: string;
   /** The DuckDB type the extract stores it as (`ExtractColumn.duckdbType`). */
   readonly duckdbType: string;
}

/** A read of a Snowflake extract query, and the checks that keep it exact. */
export interface SnowflakeExtractRead {
   /** The Snowflake SQL the passthrough runs. */
   readonly originSql: string;
   /** Each check column the origin computes, with the output column it checks. */
   readonly checks: readonly {
      readonly check: string;
      readonly column: string;
   }[];
   /** The DuckDB SELECT over `relation` (the passthrough) that stores the columns. */
   select(relation: string): string;
}

/** A double-quoted identifier, as both Snowflake and DuckDB write one. */
function quoted(name: string): string {
   return `"${name.replace(/"/g, '""')}"`;
}

/** The timestamp types Snowflake declares a precision for. */
const SNOWFLAKE_TIMESTAMPS = new Set([
   "TIMESTAMP_NTZ",
   "TIMESTAMP_LTZ",
   "TIMESTAMP_TZ",
   "DATETIME",
]);

/** Whether `originType` is a timestamp whose values may hold digits past the microsecond. */
export function finerThanMicroseconds(originType: string): boolean {
   const t = parseSnowflakeType(originType);
   if (!t || !SNOWFLAKE_TIMESTAMPS.has(t.base)) return false;
   const precision = t.args[0] === undefined ? 9 : Number(t.args[0]);
   return !(Number.isInteger(precision) && precision <= 6);
}

/**
 * The read of `sql` (the extract query, Malloy's compiled Snowflake SQL)
 * storing `columns`, each as its describe chose.
 */
export function snowflakeExtractRead(
   sql: string,
   columns: readonly SnowflakeReadColumn[],
): SnowflakeExtractRead {
   const body = sql.replace(/[\s;]+$/, "");
   const taken = new Set(columns.map((c) => c.name));
   const checks: { check: string; column: string }[] = [];
   for (const c of columns) {
      if (!finerThanMicroseconds(c.originType)) continue;
      let check = `__extract_sub_us_${checks.length}`;
      while (taken.has(check)) check = `_${check}`;
      taken.add(check);
      checks.push({ check, column: c.name });
   }
   const originSql =
      checks.length === 0
         ? body
         : `SELECT q.*, ${checks
              .map(
                 (k) =>
                    `COALESCE(MOD(DATE_PART(NANOSECOND, q.${quoted(k.column)}), 1000) <> 0, FALSE) AS ${quoted(k.check)}`,
              )
              .join(", ")} FROM (${body}) q`;
   return {
      originSql,
      checks,
      select: (relation) =>
         `SELECT ${columns
            .map(
               (c) =>
                  `CAST(${quoted(c.name)} AS ${c.duckdbType}) AS ${quoted(c.name)}`,
            )
            .join(", ")} FROM ${relation}`,
   };
}

/**
 * The DuckDB statement, over the staged rows `staged`, that answers one row
 * with one boolean per check: true when a value of that column has a digit
 * past the microsecond. Undefined when the read has no check.
 */
export function subMicrosecondCheckSql(
   read: SnowflakeExtractRead,
   staged: string,
): string | undefined {
   if (read.checks.length === 0) return undefined;
   return `SELECT ${read.checks
      .map(
         (k) =>
            `COALESCE(bool_or(${quoted(k.check)}), FALSE) AS ${quoted(k.check)}`,
      )
      .join(", ")} FROM ${staged}`;
}

/** Why the staged rows cannot be stored exactly, from {@link subMicrosecondCheckSql}'s row. */
export function subMicrosecondProblems(
   read: SnowflakeExtractRead,
   row: Record<string, unknown>,
): string[] {
   return read.checks
      .filter((k) => row[k.check] === true)
      .map(
         (k) =>
            `${k.column} holds a timestamp with a digit past the microsecond, which DuckDB's timestamp would drop; cast it at the origin to a precision of 6 or less`,
      );
}

/** DuckDB's integer types, which hold a scale-0 NUMBER exactly when it arrives as one. */
const INTEGERS = new Set([
   "TINYINT",
   "SMALLINT",
   "INTEGER",
   "BIGINT",
   "HUGEINT",
   "UTINYINT",
   "USMALLINT",
   "UINTEGER",
   "UBIGINT",
   "UHUGEINT",
]);

/** DuckDB's naive timestamps at microsecond precision or finer. */
const NAIVE_FINE = new Set(["TIMESTAMP", "TIMESTAMP_NS"]);

/** Whether a value of `arrived` casts to `stored` with nothing lost. */
function holdsExactly(stored: string, arrived: string): boolean {
   const s = stored.toUpperCase().replace(/\s+/g, " ").trim();
   const a = arrived.toUpperCase().replace(/\s+/g, " ").trim();
   if (s === a) return true;
   const sd = /^DECIMAL\((\d+),\s*(\d+)\)$/.exec(s);
   if (sd) {
      const ad = /^DECIMAL\((\d+),\s*(\d+)\)$/.exec(a);
      if (ad) return ad[2] === sd[2];
      return sd[2] === "0" && INTEGERS.has(a);
   }
   if (s === "TIMESTAMP") return NAIVE_FINE.has(a);
   if (s === "TIMESTAMP WITH TIME ZONE") {
      return a === "TIMESTAMPTZ" || a === "TIMESTAMP WITH TIME ZONE";
   }
   return false;
}

/**
 * The columns of `read` that the passthrough delivers (`arrived`, each
 * column's DuckDB type from a `DESCRIBE` of the passthrough) as a type its
 * stored type cannot hold exactly, or that it does not deliver at all: each
 * a reason the build refuses. Empty when every column arrives exactly.
 */
export function arrivedTypeProblems(
   columns: readonly SnowflakeReadColumn[],
   read: SnowflakeExtractRead,
   arrived: ReadonlyMap<string, string>,
): string[] {
   const problems: string[] = [];
   for (const c of columns) {
      const a = arrived.get(c.name);
      if (a === undefined) {
         problems.push(`${c.name} is not in what the passthrough read`);
      } else if (!holdsExactly(c.duckdbType, a)) {
         problems.push(
            `${c.name} (${c.originType}) arrived through the passthrough as ${a}, which does not hold it exactly as ${c.duckdbType}`,
         );
      }
   }
   for (const k of read.checks) {
      const a = arrived.get(k.check);
      if (a?.toUpperCase() !== "BOOLEAN") {
         problems.push(
            `the check of ${k.column} arrived through the passthrough as ${a ?? "nothing"}, not BOOLEAN`,
         );
      }
   }
   return problems;
}
