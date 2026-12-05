// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Snowflake's exact read of an extract (docs/extracts.md, "Origins"), run
 * through DuckDB's `snowflake` passthrough (passthrough/snowflake.ts, on a
 * session pinned to UTC):
 *
 *  - **Timestamps travel as integers.** Each `timestamp` and `timestamptz`
 *    column leaves Snowflake as its microseconds since the epoch
 *    (`DATE_PART(EPOCH_MICROSECOND, …)::NUMBER(18,0)`) and is rebuilt in
 *    DuckDB (`make_timestamp`, and `timezone('UTC', …)` for a
 *    `timestamptz`). That holds Snowflake's whole range, years 1 to 9999,
 *    where the passthrough's nanosecond timestamps hold years 1677 to 2262
 *    only. An NTZ is its wall clock, an LTZ and a TZ their instant: an LTZ
 *    is stored as its UTC wall clock, a `TIMESTAMP`; a TZ keeps the instant,
 *    not its offset.
 *  - **What arrives.** A rebuilt column that arrives as anything but an
 *    integer of at least 18 digits fails the build, not retryable (it does
 *    not match the schema of its read): its value would not be the
 *    microseconds sent.
 *  - **Sub-microsecond digits.** One check column per timestamp, computed
 *    in Snowflake: its type and its value to the nanosecond when the value
 *    has a digit past the microsecond, else NULL. A non-NULL check fails the
 *    build with `extract-precision-lost`, before it commits.
 */

import type { components } from "../../../api";
import {
   extractTargetFormOf,
   type PlannedExtract,
} from "../domain/extract_generation";
import { fromSubselect } from "../subselect";

type ExtractFinding = components["schemas"]["ExtractFinding"];

/** The read, as extract_origin_read.ts's `ExtractOriginRead` takes it. */
interface SnowflakeRead {
   readonly sql: string;
   readonly checks: readonly string[];
   findings(row: Record<string, unknown>): ExtractFinding[];
   select?(relation: string): string;
   bounded(bound: (sql: string) => string): SnowflakeRead;
}

/** A double-quoted identifier, as Snowflake and DuckDB both write one. */
function quoted(name: string): string {
   return `"${name.replace(/"/g, '""')}"`;
}

/** A DuckDB string literal. */
function literal(text: string): string {
   return `'${text.replace(/'/g, "''")}'`;
}

/** Whether a plan column is a timestamp, which travels as an integer. */
function isTimestamp(type: string): boolean {
   return type === "timestamp" || type === "timestamptz";
}

/** The check column of the `i`th timestamp: by position, never by its name. */
const checkOf = (i: number) => `__publisher_sub_us_${i}`;

/**
 * The DuckDB expression that rebuilds `column` from its microseconds, or
 * fails the build when it did not arrive as an integer that holds them.
 */
function rebuilt(column: string, type: string, label: string): string {
   const c = quoted(column);
   const ts = `make_timestamp(CAST(${c} AS BIGINT))`;
   const exact =
      `typeof(${c}) IN ('BIGINT', 'HUGEINT') OR ` +
      `regexp_full_match(typeof(${c}), 'DECIMAL\\((1[89]|[23][0-9]),0\\)')`;
   const refused = `error(${literal(`${label}.${column} arrived through the Snowflake passthrough as `)} || typeof(${c}) || ${literal(", which does not match the schema of its read: its microseconds since the epoch, in an integer of 18 digits")})`;
   return `CASE WHEN ${exact} THEN ${type === "timestamptz" ? `timezone('UTC', ${ts})` : ts} ELSE ${refused} END`;
}

/** A Malloy name in a fix: backquoted unless it is a plain identifier. */
function malloyName(name: string): string {
   return /^[A-Za-z_][A-Za-z0-9_]*$/.test(name)
      ? name
      : `\`${name.replace(/`/g, "\\`")}\``;
}

/** `planned`'s read from a Snowflake origin. */
export function snowflakeOriginRead(planned: PlannedExtract): SnowflakeRead {
   const timestamps = planned.columns.filter((c) => isTimestamp(c.type));
   const bounded = (bound: (sql: string) => string) =>
      snowflakeOriginRead({ ...planned, sql: bound(planned.sql) });
   if (timestamps.length === 0) {
      return { sql: planned.sql, checks: [], findings: () => [], bounded };
   }
   const label = planned.label ?? planned.queryName;
   const body = planned.sql.replace(/[\s;]+$/, "");
   const q = (name: string) => `q.${quoted(name)}`;
   const columns = planned.columns.map((c) =>
      isTimestamp(c.type)
         ? `DATE_PART(EPOCH_MICROSECOND, ${q(c.name)})::NUMBER(18,0) AS ${quoted(c.name)}`
         : q(c.name),
   );
   // The value as text to the nanosecond, with its offset for a TZ; an NTZ
   // and an LTZ (UTC, as the session is pinned) as their wall clock.
   const checks = timestamps.map((c, i) => {
      const format =
         c.type === "timestamptz"
            ? "YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM"
            : "YYYY-MM-DD HH24:MI:SS.FF9";
      return `IFF(MOD(DATE_PART(NANOSECOND, ${q(c.name)}), 1000) <> 0, SYSTEM$TYPEOF(${q(c.name)}) || ' ' || TO_VARCHAR(${q(c.name)}, '${format}'), NULL) AS ${quoted(checkOf(i))}`;
   });
   const sql = `SELECT ${[...columns, ...checks].join(", ")} FROM (\n${body}\n) q`;
   return {
      sql,
      checks: timestamps.map((_, i) => checkOf(i)),
      select: (relation) =>
         `SELECT * REPLACE (${timestamps
            .map(
               (c) => `${rebuilt(c.name, c.type, label)} AS ${quoted(c.name)}`,
            )
            .join(", ")}) ${fromSubselect(relation, "__snowflake")}`,
      bounded,
      findings: (row) =>
         timestamps.flatMap((c, i) => {
            const v = row[checkOf(i)];
            if (v === null || v === undefined) return [];
            return [subMicrosecondFinding(planned, label, c, String(v))];
         }),
   };
}

/**
 * The `extract-precision-lost` finding for `column`, from its check's text:
 * `SYSTEM$TYPEOF`'s type (`TIMESTAMP_NTZ(9)[SB16]`), a space, the value.
 */
function subMicrosecondFinding(
   planned: PlannedExtract,
   label: string,
   column: { name: string; type: string },
   check: string,
): ExtractFinding {
   const m = /^(\S+) (.*)$/s.exec(check);
   const fallback =
      column.type === "timestamptz" ? "TIMESTAMP_TZ" : "TIMESTAMP_NTZ";
   const originType = m ? m[1].replace(/\[[^\]]*\]$/, "") : fallback;
   const value = m ? m[2] : check;
   // The type's name before its precision: `TIMESTAMP_NTZ(9)` is `TIMESTAMP_NTZ`.
   const base = originType.replace(/\(.*$/, "").trim().toUpperCase();
   const kind =
      base === "TIMESTAMP_LTZ" || base === "TIMESTAMP_TZ"
         ? base
         : base === "TIMESTAMP_NTZ" || base === "DATETIME"
           ? "TIMESTAMP_NTZ"
           : fallback;
   const target = extractTargetFormOf(planned);
   return {
      code: "extract-precision-lost",
      severity: "error",
      location: {
         file: planned.modelPath,
         line: planned.line,
         ...target,
         column: column.name,
      },
      message: `${label}.${column.name} holds ${value} on ${planned.originConnection}, a ${originType} with a digit past the microsecond; the extract stores timestamps to the microsecond`,
      why: "an extract must hold every value exactly, and its timestamps hold microseconds",
      fix: [
         {
            requiresConfirmation: true,
            note: "truncates to the microsecond at the origin",
            edits: [
               {
                  kind: "set_query_column",
                  ...target,
                  column: column.name,
                  expression: `${malloyName(column.name)}::"${kind}(6)"`,
               },
            ],
         },
      ],
   };
}
