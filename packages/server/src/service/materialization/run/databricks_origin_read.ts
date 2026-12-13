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
import { DATABRICKS } from "../../dialects/databricks";
import { quoteIdentifier } from "../../quoting";
import type { PlannedExtract } from "../domain/extract_generation";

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
         .map(
            (m) =>
               `'${m.f.name.replace(/\\/g, "\\\\").replace(/'/g, "\\'")}', ${m.value}`,
         )
         .join(", ")}) END`;
   }
   return undefined;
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
   return `SELECT ${list.join(", ")} FROM (\n${sql}\n) AS __o`;
}

/**
 * Databricks' exact read of an extract (an `ExtractOriginRead`), from the
 * columns the staged build `described` at the origin: it wraps the SQL it is
 * given (the query as planned, or its delta, bounded on the origin's own
 * types) so every value the driver would hand over inexactly is written as
 * text ({@link databricksExactSelect}). It checks nothing more: a
 * Databricks timestamp holds microseconds and a decimal no NaN, so every
 * value the describe maps is one the copy holds.
 */
export function databricksOriginRead(
   _planned: PlannedExtract,
   described?: readonly ExtractDescribedColumn[],
): {
   wrap(sql: string): string;
   readonly checks: readonly string[];
   findings(): [];
} {
   if (described === undefined) {
      throw new Error(
         "a Databricks origin is read only by a staged read, which describes its columns first",
      );
   }
   return {
      wrap: (sql) => databricksExactSelect(sql, described),
      checks: [],
      findings: () => [],
   };
}
