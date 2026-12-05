// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A DuckDB origin's exact read (docs/extracts.md, "Origins"), for the types
 * the copy stores narrower than the origin, at the top of a column or
 * anywhere inside a list or a struct:
 *
 * - a `TIMESTAMP_NS` is stored as `TIMESTAMP`: timestamps map to
 *   microseconds;
 * - a `HUGEINT` or `UHUGEINT` is stored as `DECIMAL(38,0)`: DuckLake writes
 *   neither exactly.
 *
 * Each such column is read as the type the copy stores, and a check column
 * per column and kind holds the column's text on a row with a value that
 * type cannot hold (a digit past the microsecond, or more than 38 digits),
 * NULL otherwise: the build reads the first (`min`) of each and fails
 * `extract-precision-lost` before anything commits
 * (extract_origin_read.ts).
 */

import type { components } from "../../../api";
import { type DuckdbType, parseDuckdbType } from "../../extracts/duckdb_type";
import {
   castHead,
   type ExtractDescribedColumn,
} from "../../extracts/extract_types";
import { quoteIdentifier, sqlStringLiteral } from "../../quoting";
import { STORAGE_DIALECT } from "../domain/dialect";
import type { PlannedExtract } from "../domain/extract_generation";
import { extractTargetFormOf } from "../domain/extract_generation";
import { fromSubselect } from "../subselect";

type ExtractFinding = components["schemas"]["ExtractFinding"];

/** The largest magnitude a DECIMAL(38,0) holds. */
const DECIMAL_38_MAX = "99999999999999999999999999999999999999";

/** A value the copy's narrower type cannot hold: what each kind checks. */
interface Narrowed {
   /** A DuckDB boolean over scalar `e` of DuckDB type `name`, or undefined when `name` is not narrowed. */
   lost(e: string, name: string): string | undefined;
   /** The finding's message after `<path> holds <value> on <conn>, a <origin type>`. */
   readonly says: string;
   readonly why: string;
   /** The Malloy cast a top-level column's fix writes, or none. */
   readonly cast?: { readonly type: string; readonly note: string };
}

const NARROWED: readonly Narrowed[] = [
   {
      lost: (e, name) =>
         name === "TIMESTAMP_NS" ? `(epoch_ns(${e}) % 1000 <> 0)` : undefined,
      says: "with a digit past the microsecond; the extract stores timestamps to the microsecond",
      why: "an extract must hold every value exactly, and its timestamps hold microseconds",
      cast: {
         type: "timestamp",
         note: "truncates to the microsecond at the origin",
      },
   },
   {
      lost: (e, name) =>
         name === "HUGEINT"
            ? `(${e} > ${DECIMAL_38_MAX}::HUGEINT OR ${e} < -${DECIMAL_38_MAX}::HUGEINT)`
            : name === "UHUGEINT"
              ? `(${e} > ${DECIMAL_38_MAX}::UHUGEINT)`
              : undefined,
      says: "with more than 38 digits; the extract stores it as a DECIMAL(38,0)",
      why: "an extract must hold every value exactly, and a DECIMAL(38,0) holds 38 digits",
   },
];

/**
 * A DuckDB boolean over `e`, of type `t`: whether any value in it is one
 * `kind` loses. Undefined when `t` holds no type `kind` narrows.
 */
function loses(
   kind: Narrowed,
   e: string,
   t: DuckdbType,
   depth = 0,
): string | undefined {
   switch (t.kind) {
      case "named":
         return kind.lost(e, t.name);
      case "list": {
         const x = `__e${depth}`;
         const inner = loses(kind, x, t.element, depth + 1);
         return inner === undefined
            ? undefined
            : `list_bool_or(list_transform(${e}, lambda ${x}: ${inner}))`;
      }
      case "struct": {
         const parts = t.fields.flatMap((f) => {
            const inner = loses(
               kind,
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

/** The `i`th check column, named by position. */
const checkOf = (i: number) => `__publisher_precision_${i}`;

/**
 * `planned`'s read from a DuckDB origin whose columns are `described` at
 * build: the query it wraps, with each narrowed column read as its stored
 * type and a check column per narrowed column and kind. Without a describe,
 * or with nothing narrowed, the query as it is.
 */
export function duckdbOriginRead(
   planned: PlannedExtract,
   described?: readonly ExtractDescribedColumn[],
): {
   wrap(sql: string): string;
   checks: string[];
   findings(row: Record<string, unknown>): ExtractFinding[];
} {
   const watched = (described ?? []).flatMap((c) => {
      let type: DuckdbType;
      try {
         type = parseDuckdbType(c.originType);
      } catch {
         return [];
      }
      const ref = `__o.${quoteIdentifier(c.name, STORAGE_DIALECT)}`;
      return NARROWED.flatMap((kind) => {
         const check = loses(kind, ref, type);
         return check === undefined
            ? []
            : [{ column: c, kind, check, top: type.kind === "named", ref }];
      });
   });
   if (watched.length === 0) {
      return { wrap: (sql) => sql, checks: [], findings: () => [] };
   }
   const narrowed = new Set(watched.map((w) => w.column.name));
   const projection = described!
      .map((c) => {
         const q = quoteIdentifier(c.name, STORAGE_DIALECT);
         // TRY_CAST: a value the type cannot hold reads NULL, and its check
         // fails the build.
         return narrowed.has(c.name) && c.duckdbType !== undefined
            ? `TRY_CAST(__o.${q} AS ${c.duckdbType}) AS ${q}`
            : `__o.${q}`;
      })
      .join(", ");
   const checks = watched
      .map(
         (w, i) =>
            `CASE WHEN coalesce(${w.check}, false) THEN ${
               w.top
                  ? `CAST(${w.ref} AS VARCHAR)`
                  : `CAST(to_json(${w.ref}) AS VARCHAR)`
            } END AS ${quoteIdentifier(checkOf(i), STORAGE_DIALECT)}`,
      )
      .join(", ");
   const label = planned.label ?? planned.queryName;
   const target = extractTargetFormOf(planned);
   return {
      wrap: (sql) =>
         `SELECT ${projection}, ${checks} ${fromSubselect(sql, "__o")}`,
      checks: watched.map((_, i) => checkOf(i)),
      findings: (row) =>
         watched.flatMap((w, i): ExtractFinding[] => {
            const value = row[checkOf(i)];
            if (value === null || value === undefined) return [];
            const cast = w.top ? w.kind.cast : undefined;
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
                  message: `${label}.${w.column.name} holds ${String(value)} on ${planned.originConnection}, a ${w.column.originType} ${w.kind.says}`,
                  why: w.kind.why,
                  // No edit casts a member inside a list or a struct.
                  fix: cast
                     ? [
                          {
                             requiresConfirmation: true,
                             note: cast.note,
                             edits: [
                                {
                                   kind: "set_query_column",
                                   ...target,
                                   column: w.column.name,
                                   expression: `${castHead(w.column.name)}::${cast.type}`,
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
