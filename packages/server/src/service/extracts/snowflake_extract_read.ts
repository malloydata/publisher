// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How an extract's build reads a Snowflake origin's rows into DuckDB
 * exactly, as pure SQL text and checks (design §7, "The build read path":
 * DuckDB's `snowflake` extension, as a `storage=` build reads today,
 * run/passthrough/snowflake.ts, on a session aligned with Malloy's live
 * settings by that module's `tagSnowflakeSession`).
 *
 * The passthrough's own conversion is not trusted to be exact:
 *
 *  - **Timestamps travel as integers.** Each `TIMESTAMP_NTZ`, `_LTZ` and
 *    `_TZ` column leaves the origin as its microseconds since the epoch
 *    (`DATE_PART(EPOCH_MICROSECOND, ts)::NUMBER(18,0)`) and is rebuilt in
 *    DuckDB (`make_timestamp(us)`, and `timezone('UTC', …)` for a stored
 *    `TIMESTAMP WITH TIME ZONE`). That is exact over Snowflake's whole range,
 *    years 1 to 9999, where the passthrough's nanosecond Arrow timestamps
 *    cannot hold a year outside 1677 to 2262, and it needs no zone: an NTZ
 *    is its wall clock, an LTZ and a TZ their instant. So an LTZ is stored as
 *    its UTC wall clock, a plain `TIMESTAMP`, which Malloy types `timestamp`
 *    as it types the origin; a TZ keeps the instant, not its offset (design
 *    §7).
 *  - **What arrives.** Before reading rows, the build describes the
 *    passthrough (`DESCRIBE SELECT * FROM snowflake_query(…)`, a `LIMIT 0`)
 *    and {@link arrivedTypeProblems} refuses any column the passthrough
 *    delivers as a type that cannot hold every value the origin's type
 *    can: a DECIMAL of another scale or fewer digits, an integer whose range
 *    is short of `10^p - 1`, a NUMBER read as a DOUBLE, or a timestamp that
 *    arrives as anything but its integer.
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
 *  - **The cast.** {@link SnowflakeExtractRead.select} writes each column as
 *    its described DuckDB type and leaves the check columns out. Every cast
 *    it makes is exact once the checks above pass.
 *
 * The extract query is closed on a line of its own, so a trailing `--`
 * comment in it ends before the wrapper's `)`.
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
   /** The origin's type, as the describe wrote it (`DescribedExtractColumn.originType`: `TIMESTAMP_NTZ(9)`). */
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

/** The timestamp types, which travel as integers. */
const SNOWFLAKE_TIMESTAMPS = new Set([
   "TIMESTAMP_NTZ",
   "TIMESTAMP_LTZ",
   "TIMESTAMP_TZ",
   "DATETIME",
]);

/** Whether `originType` is a Snowflake timestamp. */
function isTimestamp(originType: string): boolean {
   const base = parseSnowflakeType(originType)?.base;
   return base !== undefined && SNOWFLAKE_TIMESTAMPS.has(base);
}

/** Whether `originType` is a timestamp whose values may hold digits past the microsecond. */
export function finerThanMicroseconds(originType: string): boolean {
   const t = parseSnowflakeType(originType);
   if (!t || !SNOWFLAKE_TIMESTAMPS.has(t.base)) return false;
   const precision = t.args[0] === undefined ? 9 : Number(t.args[0]);
   return !(Number.isInteger(precision) && precision <= 6);
}

/** The format a value a check reports is written in: to the nanosecond, with its offset when it has one. */
function valueFormat(originType: string): string {
   const base = parseSnowflakeType(originType)?.base;
   return base === "TIMESTAMP_LTZ" || base === "TIMESTAMP_TZ"
      ? "YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM"
      : "YYYY-MM-DD HH24:MI:SS.FF9";
}

/** How a column is written into the store, from what the passthrough delivers. */
function storedExpression(c: SnowflakeReadColumn): string {
   const name = quoted(c.name);
   if (isTimestamp(c.originType)) {
      const ts = `make_timestamp(CAST(${name} AS BIGINT))`;
      return c.duckdbType.toUpperCase() === "TIMESTAMP WITH TIME ZONE"
         ? `timezone('UTC', ${ts})`
         : ts;
   }
   return `CAST(${name} AS ${c.duckdbType})`;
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
   const timestamps: string[] = [];
   for (const c of columns) {
      if (isTimestamp(c.originType)) timestamps.push(c.name);
      if (!finerThanMicroseconds(c.originType)) continue;
      let check = `__extract_sub_us_${checks.length}`;
      while (taken.has(check)) check = `_${check}`;
      taken.add(check);
      checks.push({ check, column: c.name, originType: c.originType });
   }
   const extra = [
      ...timestamps.map(
         (t) =>
            `DATE_PART(EPOCH_MICROSECOND, q.${quoted(t)})::NUMBER(18,0) AS ${quoted(t)}`,
      ),
      ...checks.map(
         (k) =>
            `IFF(MOD(DATE_PART(NANOSECOND, q.${quoted(k.column)}), 1000) <> 0, TO_VARCHAR(q.${quoted(k.column)}, '${valueFormat(k.originType)}'), NULL) AS ${quoted(k.check)}`,
      ),
   ];
   const all =
      timestamps.length === 0
         ? "q.*"
         : `q.* EXCLUDE (${timestamps.map(quoted).join(", ")})`;
   const originSql =
      extra.length === 0
         ? body
         : `SELECT ${all}, ${extra.join(", ")} FROM (\n${body}\n) q`;
   return {
      originSql,
      checks,
      select: (relation) =>
         `SELECT ${columns
            .map((c) => `${storedExpression(c)} AS ${quoted(c.name)}`)
            .join(", ")} FROM ${relation}`,
   };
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

/** The most decimal digits each signed DuckDB integer type holds every value of. */
const INTEGER_DIGITS: Readonly<Record<string, number>> = {
   TINYINT: 2,
   SMALLINT: 4,
   INTEGER: 9,
   BIGINT: 18,
   HUGEINT: 38,
};

/** A type name, upper-cased with its spacing normalized. */
function normal(type: string): string {
   return type
      .toUpperCase()
      .replace(/\s+/g, " ")
      .replace(/\s*,\s*/g, ",")
      .trim();
}

/** Whether an exact number type `arrived` holds every value of `NUMBER(p,s)`. */
function holdsNumber(p: number, s: number, arrived: string): boolean {
   const d = /^DECIMAL\((\d+),(\d+)\)$/.exec(arrived);
   if (d) return Number(d[2]) === s && Number(d[1]) >= p;
   const digits = INTEGER_DIGITS[arrived];
   return s === 0 && digits !== undefined && digits >= p;
}

/** Whether a value of `arrived` stores as `column` with nothing lost. */
function holdsExactly(column: SnowflakeReadColumn, arrived: string): boolean {
   const a = normal(arrived);
   const t = parseSnowflakeType(column.originType);
   if (isTimestamp(column.originType)) {
      // Microseconds since the epoch: 18 digits hold years 1 to 9999.
      return holdsNumber(18, 0, a);
   }
   if (
      t &&
      (t.base === "NUMBER" || t.base === "DECIMAL" || t.base === "NUMERIC")
   ) {
      const p = t.args[0] === undefined ? 38 : Number(t.args[0]);
      const s = t.args[1] === undefined ? 0 : Number(t.args[1]);
      return holdsNumber(p, s, a);
   }
   return a === normal(column.duckdbType);
}

/**
 * The columns of `read` that the passthrough delivers (`arrived`, each
 * column's DuckDB type from a `DESCRIBE` of the passthrough) as a type that
 * cannot hold every value of the column's origin type, or that it does not
 * deliver at all: each a reason the build refuses. Empty when every column
 * arrives exactly.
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
      } else if (!holdsExactly(c, a)) {
         problems.push(
            isTimestamp(c.originType)
               ? `${c.name} (${c.originType}) arrived through the passthrough as ${a}, not as its microseconds since the epoch in an integer of 18 digits`
               : `${c.name} (${c.originType}) arrived through the passthrough as ${a}, which does not hold every value of it`,
         );
      }
   }
   for (const k of read.checks) {
      const a = arrived.get(k.check);
      if (a === undefined || normal(a) !== "VARCHAR") {
         problems.push(
            `the check of ${k.column} arrived through the passthrough as ${a ?? "nothing"}, not VARCHAR`,
         );
      }
   }
   return problems;
}
