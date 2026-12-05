// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * SQL Server's exact read of an extract (an `ExtractOriginRead`), staged
 * through its Malloy connection's stream (extract_staged_build.ts), by
 * each column's type as the origin describes it at build.
 *
 * The connector's rows are not exact as it decodes them: a `decimal`,
 * `numeric`, `money` or `bigint` arrives as a JavaScript number, rounded
 * past 2^53, and a `datetime2`, `datetimeoffset`, `datetime` or `date` as
 * a `Date`, cut to the millisecond. So the read renders each such column
 * as text at the origin, which the staged load casts into the column's
 * described type: a decimal or `bigint` as its digits, `money` with all
 * four decimals (style 2), a timestamp in ISO 8601 to its last digit
 * (style 126, a `datetimeoffset` with its offset), and a date in ISO 8601
 * (style 23). An integer, a `bit` (which the
 * connector gives as 0 or 1) and a `float` or `real` (a double, exact as
 * JSON writes it) are read as they come.
 *
 * A `datetime2` or `datetimeoffset` may hold a 100-nanosecond digit, which
 * the copy cannot: a check column per such column is 0 on a row that does,
 * and the build fails `extract-precision-lost` before anything commits.
 */

import type { components } from "../../../api";
import { SQLSERVER } from "../../dialects/sqlserver";
import { quoteIdentifier } from "../../quoting";
import {
   extractTargetFormOf,
   type ExtractColumn,
   type PlannedExtract,
} from "../domain/extract_generation";
import { sqlserverSubselect } from "../sqlserver_subselect";
import type { ExtractDescribedColumn } from "../../extracts/extract_types";

type ExtractFinding = components["schemas"]["ExtractFinding"];

const q = (name: string) => quoteIdentifier(name, SQLSERVER.type);

/** An origin type's name, lower-cased, without its arguments: `datetime2(7)` is `datetime2`. */
const baseOf = (originType: string | undefined) =>
   (originType ?? "")
      .trim()
      .toLowerCase()
      .replace(/\s*\(.*$/, "");

/** How a column of each origin type is rendered as exact text, `{}` standing for it. */
const RENDERED: Readonly<Record<string, string>> = {
   decimal: "CONVERT(nvarchar(64), {})",
   numeric: "CONVERT(nvarchar(64), {})",
   bigint: "CONVERT(nvarchar(64), {})",
   money: "CONVERT(nvarchar(64), {}, 2)",
   smallmoney: "CONVERT(nvarchar(64), {}, 2)",
   datetime: "CONVERT(nvarchar(40), {}, 126)",
   smalldatetime: "CONVERT(nvarchar(40), {}, 126)",
   datetime2: "CONVERT(nvarchar(40), {}, 126)",
   datetimeoffset: "CONVERT(nvarchar(40), {}, 126)",
   date: "CONVERT(nchar(10), {}, 23)",
};

/** The origin types that may hold a digit past the microsecond. */
const SUB_MICROSECOND = new Set(["datetime2", "datetimeoffset"]);

/** The read of `planned` from a SQL Server origin (see the module comment). */
export function sqlserverOriginRead(
   planned: PlannedExtract,
   described: readonly ExtractDescribedColumn[] = [],
): {
   wrap(sql: string): string;
   checks: string[];
   witnesses: Record<string, string>;
   findings(row: Record<string, unknown>): ExtractFinding[];
} {
   const originType = new Map(described.map((c) => [c.name, c.originType]));
   const column = (c: ExtractColumn) => `__o.${q(c.name)}`;
   const timed = planned.columns.filter((c) =>
      SUB_MICROSECOND.has(baseOf(originType.get(c.name))),
   );
   // By position, so a check never meets an output column's name.
   const checkOf = (i: number) => `__publisher_subus_${i}`;
   const witnessOf = (i: number) => `__publisher_witness_${i}`;
   const flagged = (c: ExtractColumn) =>
      `DATEPART(nanosecond, ${column(c)}) % 1000 <> 0`;
   const select = [
      ...planned.columns.map((c) => {
         const base = baseOf(originType.get(c.name));
         const value = Object.hasOwn(RENDERED, base)
            ? RENDERED[base].replace("{}", () => column(c))
            : column(c);
         return `${value} AS ${q(c.name)}`;
      }),
      // Each check is 0 on a flagged row, its witness the value's text there.
      ...timed.flatMap((c, i) => [
         `CASE WHEN ${flagged(c)} THEN 0 ELSE 1 END AS ${q(checkOf(i))}`,
         `CASE WHEN ${flagged(c)} THEN CONVERT(nvarchar(40), ${column(c)}, 126) END AS ${q(witnessOf(i))}`,
      ]),
   ].join(", ");
   const wrap = (sql: string) => {
      const sub = sqlserverSubselect(sql, "__o");
      return `${sub.with}SELECT ${select} ${sub.from}`;
   };
   const label = planned.label ?? planned.queryName;
   return {
      wrap,
      checks: timed.map((_, i) => checkOf(i)),
      witnesses: Object.fromEntries(
         timed.map((_, i) => [checkOf(i), witnessOf(i)]),
      ),
      findings: (row) =>
         timed.flatMap((c, i): ExtractFinding[] =>
            // The least value of an empty read is NULL: no row, nothing lost.
            Number(row[checkOf(i)] ?? 1) !== 0
               ? []
               : [
                    {
                       code: "extract-precision-lost",
                       severity: "error",
                       location: {
                          file: planned.modelPath,
                          line: planned.line,
                          ...extractTargetFormOf(planned),
                       },
                       message: `${label}.${c.name} holds ${String(row[witnessOf(i)])} on ${planned.originConnection}, a ${originType.get(c.name)}, with a digit past the microsecond; the extract stores timestamps to the microsecond`,
                       why: "an extract must hold every value exactly, and a microsecond timestamp cannot hold a 100-nanosecond digit",
                       fix: [],
                    },
                 ],
         ),
   };
}
