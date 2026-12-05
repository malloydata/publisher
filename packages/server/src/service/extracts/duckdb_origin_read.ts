// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A DuckDB origin's exact read (docs/extracts.md, "Origins"): timestamps map
 * to microseconds, so a `TIMESTAMP_NS` column, at the top or anywhere inside
 * a list or a struct, is stored as `TIMESTAMP`, and a build that meets a
 * value with a digit past the microsecond fails `extract-precision-lost`
 * before anything commits.
 *
 * The read adds one check column per such output column, holding the
 * column's text on a row that holds such a value and NULL otherwise; the
 * build reads the first (`min`) of each (extract_origin_read.ts).
 */

import type { components } from "../../api";
import type { PlannedExtract } from "../materialization/domain/extract_generation";
import { extractTargetFormOf } from "../materialization/domain/extract_generation";
import type { ExtractOriginRead } from "../materialization/run/extract_origin_read";
import { quoteIdentifier, sqlStringLiteral } from "../quoting";
import { fromSubselect } from "../materialization/subselect";
import { type DuckdbType, parseDuckdbType } from "./duckdb_describe";
import { castHead, type ExtractDescribedColumn } from "./extract_types";

type ExtractFinding = components["schemas"]["ExtractFinding"];

/**
 * A DuckDB boolean over `e`, of type `t`: whether it holds a timestamp with
 * a digit past the microsecond. Undefined when `t` holds no `TIMESTAMP_NS`.
 */
function subMicrosecond(
   e: string,
   t: DuckdbType,
   depth = 0,
): string | undefined {
   switch (t.kind) {
      case "named":
         return t.name === "TIMESTAMP_NS"
            ? `(epoch_ns(${e}) % 1000 <> 0)`
            : undefined;
      case "list": {
         const x = `__e${depth}`;
         const inner = subMicrosecond(x, t.element, depth + 1);
         return inner === undefined
            ? undefined
            : `list_bool_or(list_transform(${e}, lambda ${x}: ${inner}))`;
      }
      case "struct": {
         const parts = t.fields.flatMap((f) => {
            const inner = subMicrosecond(
               `struct_extract(${e}, ${sqlStringLiteral(f.name)})`,
               f.type,
               depth,
            );
            return inner === undefined ? [] : [`coalesce(${inner}, false)`];
         });
         return parts.length === 0 ? undefined : `(${parts.join(" OR ")})`;
      }
      default:
         return undefined;
   }
}

/** The check column of the `i`th watched column, named by position. */
const checkOf = (i: number) => `__publisher_precision_${i}`;

/**
 * `planned`'s read from a DuckDB origin whose columns are `described` at
 * build: the query it wraps, plus a check column per column that holds a
 * `TIMESTAMP_NS`. Without a describe, the query as it is.
 */
export function duckdbOriginRead(
   planned: PlannedExtract,
   described?: readonly ExtractDescribedColumn[],
): ExtractOriginRead {
   const watched = (described ?? []).flatMap((c) => {
      let type: DuckdbType;
      try {
         type = parseDuckdbType(c.originType);
      } catch {
         return [];
      }
      const column = `__o.${quoteIdentifier(c.name, "duckdb")}`;
      const check = subMicrosecond(column, type);
      return check === undefined
         ? []
         : [{ column: c, check, top: type.kind === "named", ref: column }];
   });
   if (watched.length === 0) {
      return { wrap: (sql) => sql, checks: [], findings: () => [] };
   }
   const checks = watched.map(
      (w, i) =>
         `CASE WHEN coalesce(${w.check}, false) THEN ${
            w.top
               ? `CAST(${w.ref} AS VARCHAR)`
               : `CAST(to_json(${w.ref}) AS VARCHAR)`
         } END AS ${quoteIdentifier(checkOf(i), "duckdb")}`,
   );
   const watchedNames = new Set(watched.map((w) => w.column.name));
   const label = planned.label ?? planned.queryName;
   const target = extractTargetFormOf(planned);
   return {
      // Each watched column is read as the type the copy stores, so the
      // staged text is to the microsecond; its check reads the original.
      wrap: (sql) =>
         `SELECT ${described!
            .map((c) => {
               const q = quoteIdentifier(c.name, "duckdb");
               return watchedNames.has(c.name) && c.duckdbType !== undefined
                  ? `CAST(__o.${q} AS ${c.duckdbType}) AS ${q}`
                  : `__o.${q}`;
            })
            .join(", ")}, ${checks.join(", ")} ${fromSubselect(sql, "__o")}`,
      checks: watched.map((_, i) => checkOf(i)),
      findings: (row) =>
         watched.flatMap((w, i): ExtractFinding[] => {
            const value = row[checkOf(i)];
            if (value === null || value === undefined) return [];
            return [
               {
                  code: "extract-precision-lost",
                  severity: "error",
                  location: {
                     file: planned.modelPath,
                     line: planned.line,
                     ...target,
                     column: w.column.name,
                  },
                  message: `${label}.${w.column.name} holds ${String(value)} on ${planned.originConnection}, a ${w.column.originType} with a digit past the microsecond; the extract stores timestamps to the microsecond`,
                  why: "an extract must hold every value exactly, and its timestamps hold microseconds",
                  // No edit casts a member inside a list or a struct.
                  fix: w.top
                     ? [
                          {
                             requiresConfirmation: true,
                             note: "truncates to the microsecond at the origin",
                             edits: [
                                {
                                   kind: "set_query_column",
                                   ...target,
                                   column: w.column.name,
                                   expression: `${castHead(w.column.name)}::timestamp`,
                                },
                             ],
                          },
                       ]
                     : [],
               },
            ];
         }),
   };
}
