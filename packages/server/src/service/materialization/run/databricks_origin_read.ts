// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Databricks' exact read of an extract (an `ExtractOriginRead`), staged
 * through the build session the origin's streamer opens
 * (extracts/databricks_build_session.ts).
 *
 * The Databricks driver (`@databricks/sql`) hands a `decimal` over as a
 * JavaScript float, a `bigint` as a `Number` (wrong past 2^53) and a
 * `timestamp` or `timestamp_ntz` as a `Date` (milliseconds), nested values
 * included. So the read never takes those from the driver:
 * {@link databricksExactSelect} writes each such value as its text at the
 * origin (a number by `CAST(… AS STRING)`, which Spark writes plainly for a
 * decimal and as a round-trip text for a double, `NaN` and `Infinity`
 * included; a date by its ISO text; a timestamp to the microsecond with
 * `date_format`), reaching into arrays and structs, and the staged load
 * reads each text back into its described DuckDB type
 * (extracts/staged_origin_read.ts).
 */

import {
   parseDatabricksType,
   type DatabricksType,
} from "../../extracts/databricks_type";
import type { ExtractDescribedColumn } from "../../extracts/extract_types";
import type { components } from "../../../api";
import { DATABRICKS } from "../../dialects/databricks";
import { quoteIdentifier } from "../../quoting";
import { BACKSLASH, stringLiteral } from "../domain/sql_literal";
import {
   extractTargetFormOf,
   type PlannedExtract,
} from "../domain/extract_generation";

type ExtractFinding = components["schemas"]["ExtractFinding"];

/** The types the driver does not hand over exactly, each written as text. */
const AS_TEXT = new Set([
   "bigint",
   "long",
   "decimal",
   "dec",
   "numeric",
   "float",
   "real",
   "double",
   "date",
]);

const TIMESTAMPS = new Set(["timestamp", "timestamp_ltz", "timestamp_ntz"]);

const q = (name: string) => quoteIdentifier(name, DATABRICKS.type);

/**
 * `ref` (a value of type `t`) written so the driver hands it over exactly;
 * undefined when it already does.
 */
function exactExpression(
   t: DatabricksType,
   ref: string,
   depth: number,
): string | undefined {
   if (AS_TEXT.has(t.base)) return `CAST(${ref} AS STRING)`;
   if (TIMESTAMPS.has(t.base)) {
      return `date_format(${ref}, 'yyyy-MM-dd HH:mm:ss.SSSSSS')`;
   }
   if (t.element) {
      const x = `__x${depth}`;
      const inner = exactExpression(t.element, x, depth + 1);
      return inner === undefined
         ? undefined
         : `transform(${ref}, ${x} -> ${inner})`;
   }
   if (t.fields) {
      const members = t.fields.map((f) => {
         const member = `${ref}.${q(f.name)}`;
         return { f, value: exactExpression(f.type, member, depth) ?? member };
      });
      if (members.every((m) => m.value === `${ref}.${q(m.f.name)}`)) {
         return undefined;
      }
      // A NULL struct stays NULL: named_struct alone would build one of
      // NULL members.
      return `CASE WHEN ${ref} IS NULL THEN NULL ELSE named_struct(${members
         .map((m) => `${stringLiteral(m.f.name, BACKSLASH)}, ${m.value}`)
         .join(", ")}) END`;
   }
   return undefined;
}

/** The types whose values carry a calendar date. */
const DATED = new Set(["date", ...TIMESTAMPS]);

/** The first and last day a read writes as text the copy reads back exactly. */
const FIRST_DAY = "DATE'0001-01-01'";
const LAST_DAY = "DATE'9999-12-31'";

/**
 * A Spark boolean over `ref` (a value of type `t`): whether any date or
 * timestamp in it falls outside years 1 to 9999, which the read's
 * `yyyy` text cannot write exactly (Spark writes a year of the era, so 2 BC
 * would read as year 2). Undefined when `t` holds no date or timestamp.
 */
function outOfRange(
   t: DatabricksType,
   ref: string,
   depth: number,
): string | undefined {
   if (DATED.has(t.base)) {
      // A timestamp's day in the session's zone, which the build pins to UTC.
      const day = t.base === "date" ? ref : `CAST(${ref} AS DATE)`;
      return `(${day} < ${FIRST_DAY} OR ${day} > ${LAST_DAY})`;
   }
   if (t.element) {
      const x = `__y${depth}`;
      const inner = outOfRange(t.element, x, depth + 1);
      return inner === undefined
         ? undefined
         : `exists(${ref}, ${x} -> coalesce(${inner}, false))`;
   }
   if (t.fields) {
      const parts = t.fields.flatMap((f) => {
         const inner = outOfRange(f.type, `${ref}.${q(f.name)}`, depth);
         return inner === undefined ? [] : [`coalesce(${inner}, false)`];
      });
      return parts.length === 0 ? undefined : `(${parts.join(" OR ")})`;
   }
   return undefined;
}

/** The `i`th range check column, and its witness, named by position. */
const checkOf = (i: number) => `__publisher_range_${i}`;
const witnessOf = (i: number) => `__publisher_witness_${i}`;

/** Each column holding a date or timestamp, with its range check. */
function rangeChecks(
   columns: readonly Pick<ExtractDescribedColumn, "name" | "originType">[],
): { name: string; originType: string; flagged: string; top: boolean }[] {
   return columns.flatMap((c) => {
      const t = parseDatabricksType(c.originType);
      const check = t ? outOfRange(t, `__o.${q(c.name)}`, 0) : undefined;
      return check === undefined
         ? []
         : [
              {
                 name: c.name,
                 originType: c.originType,
                 flagged: `coalesce(${check}, false)`,
                 top: DATED.has(t!.base),
              },
           ];
   });
}

/**
 * The SQL that reads `sql` (the extract query) with every column the driver
 * would hand over inexactly written as its text, under its own name. The
 * query is closed on a line of its own, so a trailing `--` comment in it
 * ends there.
 */
export function databricksExactSelect(
   sql: string,
   columns: readonly Pick<ExtractDescribedColumn, "name" | "originType">[],
): string {
   const list = columns.map((c) => {
      const ref = `__o.${q(c.name)}`;
      const t = parseDatabricksType(c.originType);
      const expr = t ? exactExpression(t, ref, 0) : undefined;
      return expr === undefined ? ref : `${expr} AS ${q(c.name)}`;
   });
   // Each dated column's check, 0 on a row outside the years the text
   // writes exactly, with a witness holding the value there.
   const added = rangeChecks(columns).flatMap((c, i) => {
      const ref = `__o.${q(c.name)}`;
      const text = c.top ? `CAST(${ref} AS STRING)` : `to_json(${ref})`;
      return [
         `CASE WHEN ${c.flagged} THEN 0 ELSE 1 END AS ${q(checkOf(i))}`,
         `CASE WHEN ${c.flagged} THEN ${text} END AS ${q(witnessOf(i))}`,
      ];
   });
   return `SELECT ${[...list, ...added].join(", ")} FROM (\n${sql}\n) AS __o`;
}

/**
 * Databricks' exact read of an extract (an `ExtractOriginRead`), from the
 * columns the staged build `described` at the origin: it wraps the SQL it is
 * given (the query as planned, or its delta, bounded on the origin's own
 * types) so every value the driver would hand over inexactly is written as
 * text ({@link databricksExactSelect}). A Databricks timestamp holds
 * microseconds and a decimal no NaN; the one value the text cannot write is
 * a date or timestamp outside years 1 to 9999, which fails the build
 * (`extract-precision-lost`) before anything commits.
 */
export function databricksOriginRead(
   planned: PlannedExtract,
   described?: readonly ExtractDescribedColumn[],
): {
   wrap(sql: string): string;
   readonly checks: readonly string[];
   readonly witnesses: Readonly<Record<string, string>>;
   findings(row: Record<string, unknown>): ExtractFinding[];
} {
   if (described === undefined) {
      throw new Error(
         "a Databricks origin is read only by a staged read, which describes its columns first",
      );
   }
   const watched = rangeChecks(described);
   const label = planned.label ?? planned.queryName;
   const target = extractTargetFormOf(planned);
   return {
      wrap: (sql) => databricksExactSelect(sql, described),
      checks: watched.map((_, i) => checkOf(i)),
      witnesses: Object.fromEntries(
         watched.map((_, i) => [checkOf(i), witnessOf(i)]),
      ),
      findings: (row) =>
         watched.flatMap((c, i): ExtractFinding[] =>
            row[checkOf(i)] === null || Number(row[checkOf(i)]) !== 0
               ? []
               : [
                    {
                       code: "extract-precision-lost",
                       severity: "error",
                       location: {
                          file: planned.modelPath,
                          line: planned.line,
                          ...target,
                          column: c.name,
                       },
                       message: `${label}.${c.name} holds ${String(row[witnessOf(i)])} on ${planned.originConnection}, a ${c.originType} outside years 1 to 9999; the extract stores dates and timestamps from year 1 to 9999`,
                       why: "an extract must hold every value exactly, and a build reads dates and timestamps from year 1 to 9999",
                       fix: [],
                    },
                 ],
         ),
   };
}
