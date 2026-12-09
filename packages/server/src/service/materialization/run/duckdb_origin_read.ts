// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A DuckDB origin's exact read (docs/extracts.md, "Origins"), for the values
 * the copy cannot hold as the origin does, at the top of a column or
 * anywhere inside a list or a struct:
 *
 * - a `TIMESTAMP_NS` is stored as `TIMESTAMP`: timestamps map to
 *   microseconds, so a digit past the microsecond is lost;
 * - a `HUGEINT` or `UHUGEINT` is stored as `BIGINT` (DuckLake writes neither
 *   exactly, and Malloy reads a `DECIMAL(38,0)` as a float), so a value
 *   outside BIGINT's range is lost;
 * - an infinite date or timestamp, which a build cannot stage.
 *
 * Each such column is read as the type the copy stores (`TRY_CAST`: a value
 * it cannot hold reads NULL, and its check fails the build), and each
 * column and kind adds a check, 0 on a flagged row and 1 otherwise, with a
 * witness holding the flagged value's text: the build fails
 * `extract-precision-lost` before anything commits (extract_origin_read.ts).
 */

import type { components } from "../../../api";
import { type DuckdbType, parseDuckdbType } from "../../extracts/duckdb_type";
import {
   castHead,
   type ExtractDescribedColumn,
} from "../../extracts/extract_types";
import { identifier } from "../../malloy_text";
import { quoteIdentifier, sqlStringLiteral } from "../../quoting";
import { STORAGE_DIALECT } from "../domain/dialect";
import type { PlannedExtract } from "../domain/extract_generation";
import { extractTargetFormOf } from "../domain/extract_generation";
import { subselectFor } from "../subselect";

type ExtractFinding = components["schemas"]["ExtractFinding"];

/** BIGINT's range. */
const BIGINT_MAX = "9223372036854775807";
const BIGINT_MIN = "-9223372036854775808";

/** The DuckDB types that can hold an infinite value. */
const INFINITE = new Set([
   "DATE",
   "TIMESTAMP",
   "TIMESTAMP WITH TIME ZONE",
   "TIMESTAMP_NS",
   "TIMESTAMP_MS",
   "TIMESTAMP_S",
]);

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
         name === "TIMESTAMP_NS"
            ? `(CASE WHEN isinf(${e}) THEN false ELSE epoch_ns(${e}) % 1000 <> 0 END)`
            : undefined,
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
            ? `(${e} > ${BIGINT_MAX}::HUGEINT OR ${e} < (${BIGINT_MIN})::HUGEINT)`
            : name === "UHUGEINT"
              ? `(${e} > ${BIGINT_MAX}::UHUGEINT)`
              : undefined,
      says: "past the signed 64-bit range; the extract stores it as a BIGINT",
      why: "an extract must hold every value exactly, and a BIGINT holds the signed 64-bit range",
   },
   {
      lost: (e, name) => (INFINITE.has(name) ? `isinf(${e})` : undefined),
      says: "that is infinite; the extract stores finite dates and timestamps",
      why: "an extract must hold every value exactly, and a build stages only finite dates and timestamps",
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

/** The `i`th check column, and its witness, named by position. */
const checkOf = (i: number) => `__publisher_precision_${i}`;
const witnessOf = (i: number) => `__publisher_witness_${i}`;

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
   witnesses?: Record<string, string>;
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
   // Each narrowed column's flags, ORed: a flagged row reads NULL there.
   const flagsOf = new Map<string, string[]>();
   for (const w of watched) {
      flagsOf.set(w.column.name, [
         ...(flagsOf.get(w.column.name) ?? []),
         `coalesce(${w.check}, false)`,
      ]);
   }
   const projection = described!
      .map((c) => {
         const q = quoteIdentifier(c.name, STORAGE_DIALECT);
         const flags = flagsOf.get(c.name);
         // A flagged row's value is never staged (an infinite date would
         // not even read back): it reads NULL, and its check fails the
         // build. TRY_CAST, for a value the type cannot hold all the same.
         return flags && c.duckdbType !== undefined
            ? `CASE WHEN ${flags.join(" OR ")} THEN NULL ELSE TRY_CAST(__o.${q} AS ${c.duckdbType}) END AS ${q}`
            : `__o.${q}`;
      })
      .join(", ");
   // Each check is 0 on a flagged row, its witness the value's text there.
   const added = watched
      .flatMap((w, i) => {
         const flagged = `coalesce(${w.check}, false)`;
         const text = w.top
            ? `CAST(${w.ref} AS VARCHAR)`
            : `CAST(to_json(${w.ref}) AS VARCHAR)`;
         return [
            `CASE WHEN ${flagged} THEN 0 ELSE 1 END AS ${quoteIdentifier(checkOf(i), STORAGE_DIALECT)}`,
            `CASE WHEN ${flagged} THEN ${text} END AS ${quoteIdentifier(witnessOf(i), STORAGE_DIALECT)}`,
         ];
      })
      .join(", ");
   const label = planned.label ?? planned.queryName;
   const target = extractTargetFormOf(planned);
   return {
      wrap: (sql) => {
         const nested = subselectFor(planned.originDialect)(sql, "__o");
         return `${nested.with}SELECT ${projection}, ${added} ${nested.from}`;
      },
      checks: watched.map((_, i) => checkOf(i)),
      witnesses: Object.fromEntries(
         watched.map((_, i) => [checkOf(i), witnessOf(i)]),
      ),
      findings: (row) =>
         watched.flatMap((w, i): ExtractFinding[] => {
            if (Number(row[checkOf(i)]) !== 0 || row[checkOf(i)] === null) {
               return [];
            }
            const value = row[witnessOf(i)];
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
                                   expression: `${castHead(identifier(w.column.name))}::${cast.type}`,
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
