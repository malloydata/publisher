// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * SQL Server's exact read of an extract (an `ExtractOriginRead`), staged
 * through its Malloy connection's stream (extract_staged_build.ts), by
 * each column's type as the origin describes it at build.
 *
 * The connector's rows are not exact as it decodes them: a `decimal`,
 * `numeric`, `money` or `bigint` arrives as a JavaScript number, rounded
 * past 2^53, and a `datetime2`, `datetimeoffset`, `smalldatetime` or `date` as
 * a `Date`, cut to the millisecond. So the read renders each such column
 * as text at the origin, which the staged load casts into the column's
 * described type: a decimal or `bigint` as its digits, `money` with all
 * four decimals (style 2), a timestamp in ISO 8601 to its last digit
 * (style 126, a `datetimeoffset` with its offset), and a date in ISO 8601
 * (style 23). An integer, a `bit` (which the
 * connector gives as 0 or 1) and a `float` or `real` (a double, exact as
 * JSON writes it) are read as they come.
 *
 * Two kinds of value the copy cannot hold are checked: a `datetime2` or
 * `datetimeoffset` with a 100-nanosecond digit, and a scale-0 `decimal`
 * past 18 digits (stored as a BIGINT) outside the signed 64-bit range,
 * which is read as NULL so the load never meets it. A check column per
 * column and kind is 0 on a row that holds one, with a witness holding its
 * text, and the build fails `extract-precision-lost` before anything
 * commits.
 */

import type { components } from "../../../api";
import { SQLSERVER } from "../../dialects/sqlserver";
import { quoteIdentifier } from "../../quoting";
import {
   extractTargetFormOf,
   type ExtractColumn,
   type PlannedExtract,
} from "../domain/extract_generation";
import { subselectFor } from "../subselect";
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
   smalldatetime: "CONVERT(nvarchar(40), {}, 126)",
   datetime2: "CONVERT(nvarchar(40), {}, 126)",
   datetimeoffset: "CONVERT(nvarchar(40), {}, 126)",
   date: "CONVERT(nchar(10), {}, 23)",
};

/** A value the copy cannot hold: which columns a kind checks, and how. */
interface Narrowed {
   /** Whether a column of this origin type (lower-cased) is checked. */
   watches(originType: string): boolean;
   /** A T-SQL predicate, true when value `e` cannot be held. */
   lost(e: string): string;
   /** The flagged value's text. */
   text(e: string): string;
   /** Whether the read stages NULL in place of a flagged value, which the copy's type would refuse. */
   readonly nulled: boolean;
   /** The finding's message after `<path> holds <value> on <conn>, a <origin type>`. */
   readonly says: string;
   readonly why: string;
}

const NARROWED: readonly Narrowed[] = [
   {
      // datetime2 and datetimeoffset keep 100 nanoseconds.
      watches: (t) => /^(datetime2|datetimeoffset)\b/.test(t),
      lost: (e) => `DATEPART(nanosecond, ${e}) % 1000 <> 0`,
      text: (e) => `CONVERT(nvarchar(40), ${e}, 126)`,
      nulled: false,
      says: "with a digit past the microsecond; the extract stores timestamps to the microsecond",
      why: "an extract must hold every value exactly, and a microsecond timestamp cannot hold a 100-nanosecond digit",
   },
   {
      // A scale-0 decimal past 18 digits is stored as a BIGINT.
      watches: (t) => {
         const m = /^(?:decimal|numeric)\s*\(\s*(\d+)\s*,\s*0\s*\)$/.exec(t);
         return m !== null && Number(m[1]) > 18;
      },
      lost: (e) =>
         `(${e} > 9223372036854775807 OR ${e} < -9223372036854775808)`,
      text: (e) => `CONVERT(nvarchar(64), ${e})`,
      nulled: true,
      says: "past the signed 64-bit range; the extract stores it as a BIGINT",
      why: "an extract must hold every value exactly, and a BIGINT holds the signed 64-bit range",
   },
];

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
   const typeOf = (c: ExtractColumn) =>
      (originType.get(c.name) ?? "").trim().toLowerCase();
   const column = (c: ExtractColumn) => `__o.${q(c.name)}`;
   const watched = planned.columns.flatMap((c) =>
      NARROWED.filter((k) => k.watches(typeOf(c))).map((kind) => ({
         column: c,
         kind,
      })),
   );
   // By position, so a check never meets an output column's name.
   const checkOf = (i: number) => `__publisher_check_${i}`;
   const witnessOf = (i: number) => `__publisher_witness_${i}`;
   const select = [
      ...planned.columns.map((c) => {
         const base = baseOf(originType.get(c.name));
         const rendered = Object.hasOwn(RENDERED, base)
            ? RENDERED[base].replace("{}", () => column(c))
            : column(c);
         const nulling = watched.find((w) => w.column === c && w.kind.nulled);
         const value = nulling
            ? `CASE WHEN NOT ${nulling.kind.lost(column(c))} THEN ${rendered} END`
            : rendered;
         return `${value} AS ${q(c.name)}`;
      }),
      // Each check is 0 on a flagged row, its witness the value's text there.
      ...watched.flatMap((w, i) => [
         `CASE WHEN ${w.kind.lost(column(w.column))} THEN 0 ELSE 1 END AS ${q(checkOf(i))}`,
         `CASE WHEN ${w.kind.lost(column(w.column))} THEN ${w.kind.text(column(w.column))} END AS ${q(witnessOf(i))}`,
      ]),
   ].join(", ");
   const wrap = (sql: string) => {
      const sub = subselectFor(SQLSERVER.type)(sql, "__o");
      return `${sub.with}SELECT ${select} ${sub.from}`;
   };
   const label = planned.label ?? planned.queryName;
   return {
      wrap,
      checks: watched.map((_, i) => checkOf(i)),
      witnesses: Object.fromEntries(
         watched.map((_, i) => [checkOf(i), witnessOf(i)]),
      ),
      findings: (row) =>
         watched.flatMap((w, i): ExtractFinding[] =>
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
                       message: `${label}.${w.column.name} holds ${String(row[witnessOf(i)])} on ${planned.originConnection}, a ${originType.get(w.column.name)} ${w.kind.says}`,
                       why: w.kind.why,
                       fix: [],
                    },
                 ],
         ),
   };
}
