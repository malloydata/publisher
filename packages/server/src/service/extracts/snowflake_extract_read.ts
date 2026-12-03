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
 *    one check column per such column, computed at the origin: the value's
 *    text, to the nanosecond, when it has a digit past the microsecond
 *    (`MOD(DATE_PART(NANOSECOND, ts), 1000) <> 0`), else NULL. The build
 *    stages the rows, runs {@link subMicrosecondCheckSql} over the stage, and
 *    for each column holding such a value fails with `extract-precision-lost`
 *    ({@link subMicrosecondFindings}) before it writes the generation. That
 *    is a build failure, never a load finding: the build reports it as its
 *    `SourceFailure` (v0 `code` `extract-precision-lost`, v1 `reason`
 *    `EXTRACT_PRECISION_LOST`, not retryable, the finding as
 *    `extractFinding`). Previous generations keep serving, as for any failed
 *    build, and with none bound the extract stays `not_built`.
 *  - **`TIMESTAMP_LTZ`.** Malloy types it `timestamp`, so the copy holds its
 *    UTC wall clock as a plain `TIMESTAMP`: the origin converts it
 *    (`CONVERT_TIMEZONE('UTC', ts)::TIMESTAMP_NTZ(p)`), and it arrives
 *    naive, with no DuckDB session zone in the way.
 *  - **The cast.** {@link SnowflakeExtractRead.select} casts each column to
 *    its described DuckDB type and leaves the check columns out. Every cast
 *    it makes is exact once the two checks above pass.
 *
 * A `TIMESTAMP_TZ`'s offset is not kept (design §7): the copy holds the
 * instant, a `TIMESTAMP WITH TIME ZONE`, which Malloy types `timestamptz` as
 * it types the origin.
 */

import {
   castFix,
   type ExtractFinding,
   type ExtractTarget,
   targetFields,
   targetText,
} from "./extract_findings";
import { parseSnowflakeType } from "./snowflake_describe";

/** One output column of a Snowflake extract, as its describe chose to store it. */
export interface SnowflakeReadColumn {
   readonly name: string;
   /** The origin's type, as `DESCRIBE RESULT` wrote it (`TIMESTAMP_NTZ(9)`). */
   readonly originType: string;
   /** The DuckDB type the extract stores it as (`DescribedExtractColumn.duckdbType`). */
   readonly duckdbType: string;
   /** The Malloy text the column was written as, for a fix. */
   readonly code?: string;
}

/** A read of a Snowflake extract query, and the checks that keep it exact. */
export interface SnowflakeExtractRead {
   /** The Snowflake SQL the passthrough runs. */
   readonly originSql: string;
   /** Each check column the origin computes, with the output column it checks. */
   readonly checks: readonly {
      readonly check: string;
      readonly column: string;
      /** The column's origin type, for a finding. */
      readonly originType: string;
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
   const checks: { check: string; column: string; originType: string }[] = [];
   const ltz: { column: string; precision: number }[] = [];
   for (const c of columns) {
      const t = parseSnowflakeType(c.originType);
      if (t?.base === "TIMESTAMP_LTZ") {
         ltz.push({ column: c.name, precision: precisionOf(t.args[0]) });
      }
      if (!finerThanMicroseconds(c.originType)) continue;
      let check = `__extract_sub_us_${checks.length}`;
      while (taken.has(check)) check = `_${check}`;
      taken.add(check);
      checks.push({ check, column: c.name, originType: c.originType });
   }
   const extra = [
      ...ltz.map(
         (l) =>
            `CONVERT_TIMEZONE('UTC', q.${quoted(l.column)})::TIMESTAMP_NTZ(${l.precision}) AS ${quoted(l.column)}`,
      ),
      ...checks.map(
         (k) =>
            `IFF(MOD(DATE_PART(NANOSECOND, q.${quoted(k.column)}), 1000) <> 0, TO_VARCHAR(q.${quoted(k.column)}, '${valueFormat(k.originType)}'), NULL) AS ${quoted(k.check)}`,
      ),
   ];
   const all =
      ltz.length === 0
         ? "q.*"
         : `q.* EXCLUDE (${ltz.map((l) => quoted(l.column)).join(", ")})`;
   const originSql =
      extra.length === 0
         ? body
         : `SELECT ${all}, ${extra.join(", ")} FROM (${body}) q`;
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

/** The format a value a check reports is written in: to the nanosecond, with its offset when it has one. */
function valueFormat(originType: string): string {
   const base = parseSnowflakeType(originType)?.base;
   return base === "TIMESTAMP_LTZ" || base === "TIMESTAMP_TZ"
      ? "YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM"
      : "YYYY-MM-DD HH24:MI:SS.FF9";
}

/** A declared timestamp precision, Snowflake's default 9 when none is written. */
function precisionOf(arg: string | undefined): number {
   const p = arg === undefined ? 9 : Number(arg);
   return Number.isInteger(p) && p >= 0 && p <= 9 ? p : 9;
}

/**
 * The DuckDB statement, over the staged rows `staged`, that answers one row
 * with one value per check: the first value of that column with a digit
 * past the microsecond, as text, or NULL when it has none. Undefined when
 * the read has no check.
 */
export function subMicrosecondCheckSql(
   read: SnowflakeExtractRead,
   staged: string,
): string | undefined {
   if (read.checks.length === 0) return undefined;
   return `SELECT ${read.checks
      .map((k) => `min(${quoted(k.check)}) AS ${quoted(k.check)}`)
      .join(", ")} FROM ${staged}`;
}

/** Where a build's finding is: the extract's file and target, and the connection read. */
export interface SnowflakeReadContext {
   readonly connectionName: string;
   readonly file?: string;
   readonly target?: ExtractTarget;
}

/**
 * The findings that fail the build, from {@link subMicrosecondCheckSql}'s
 * row: one `extract-precision-lost` per column holding a value with a digit
 * past the microsecond, naming one such value, fixed by a cast to
 * microseconds at the origin. The build reports each as its
 * `SourceFailure` (v0 `code` `extract-precision-lost` with the message as
 * `reason`; v1 `reason` `EXTRACT_PRECISION_LOST`; not retryable) with the
 * finding as `extractFinding`. It is never a load finding, so the
 * origin-state rule does not apply: what serves is what any failed build
 * leaves, the previous generation, or `not_built` with none.
 */
export function subMicrosecondFindings(
   read: SnowflakeExtractRead,
   row: Record<string, unknown>,
   ctx: SnowflakeReadContext,
   columns: readonly SnowflakeReadColumn[] = [],
): ExtractFinding[] {
   const where = ctx.target !== undefined ? `${targetText(ctx.target)}.` : "";
   return read.checks
      .filter((k) => row[k.check] !== null && row[k.check] !== undefined)
      .map((k) => {
         const value = String(row[k.check]);
         const base = parseSnowflakeType(k.originType)?.base ?? "TIMESTAMP_NTZ";
         const kind = base === "DATETIME" ? "TIMESTAMP_NTZ" : base;
         const code =
            columns.find((c) => c.name === k.column)?.code ?? k.column;
         const simple = /^[A-Za-z_][\w.]*(\([^()]*\))?$/.test(code);
         return {
            code: "extract-precision-lost" as const,
            severity: "error" as const,
            location: {
               ...(ctx.file !== undefined ? { file: ctx.file } : {}),
               ...targetFields(ctx.target),
               column: k.column,
            },
            message: `${where}${k.column} holds ${value} on ${ctx.connectionName}, a ${k.originType} with a digit past the microsecond; the extract stores timestamps to the microsecond`,
            why: "an extract must hold every value exactly, and its timestamps hold microseconds",
            fix: [
               castFix(
                  ctx.target,
                  k.column,
                  `${simple ? code : `(${code})`}::"${kind}(6)"`,
                  true,
                  "truncates to the microsecond at the origin",
               ),
            ],
         };
      });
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
      if (a?.toUpperCase() !== "VARCHAR") {
         problems.push(
            `the check of ${k.column} arrived through the passthrough as ${a ?? "nothing"}, not VARCHAR`,
         );
      }
   }
   return problems;
}
