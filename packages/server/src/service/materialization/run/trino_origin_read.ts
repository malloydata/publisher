// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's exact read from a Trino origin, staged
 * (extracts/staged_origin_read.ts, its rows streamed by
 * extracts/trino_row_stream.ts): the SQL the coordinator runs around the
 * extract's SQL, or its delta, keeping every column's name and type. Three
 * things change:
 *
 * - a `timestamp with time zone`, at any depth, is moved to UTC (`AT TIME
 *   ZONE 'UTC'`), the same instant, since the protocol writes a value in its
 *   own zone, which can be a region whose wall clock repeats an hour;
 * - a row is cast to the type described, its field names quoted, so a field
 *   name `DESCRIBE OUTPUT` wrote ambiguously fails the read rather than
 *   renaming its fields;
 * - a check column is added per column holding a `timestamp(p)`,
 *   `timestamp(p) with time zone` or `time(p)` with p past 6: the first
 *   value with a digit past the microsecond, as text, which fails the build
 *   `extract-precision-lost` before it commits.
 */

import type { components } from "../../../api";
import {
   castHead,
   type ExtractDescribedColumn,
} from "../../extracts/extract_types";
import { parseTrinoType, type TrinoType } from "../../extracts/trino_type";
import { TRINO } from "../../dialects/trino";
import { identifier } from "../../malloy_text";
import { quoteIdentifier } from "../../quoting";
import {
   extractTargetFormOf,
   type PlannedExtract,
} from "../domain/extract_generation";
import { fromSubselect } from "../subselect";

type ExtractFinding = components["schemas"]["ExtractFinding"];

const q = (name: string) => quoteIdentifier(name, TRINO.type);

/** Whether `t` is a time type that may hold a digit past the microsecond. */
function finer(t: TrinoType): boolean {
   return (
      t.kind === "named" &&
      /^(timestamp|time)( with time zone)?$/.test(t.name) &&
      (t.args[0] ?? 3) > 6
   );
}

/** Whether `t` holds a type `test` is true of, at any depth. */
function holds(t: TrinoType, test: (t: TrinoType) => boolean): boolean {
   if (test(t)) return true;
   switch (t.kind) {
      case "array":
         return holds(t.element, test);
      case "map":
         return holds(t.key, test) || holds(t.value, test);
      case "row":
         return t.fields.some((f) => holds(f.type, test));
      default:
         return false;
   }
}

const zoned = (t: TrinoType) =>
   t.kind === "named" && t.name === "timestamp with time zone";

/** A fresh lambda variable per use: nested lambdas never shadow. */
function lambdaVars(): () => string {
   let n = 0;
   return () => `__e${n++}`;
}

/**
 * `t` written back as Trino reads it, every row field's name quoted.
 * `DESCRIBE OUTPUT` writes a field name unquoted, so `row(a integer, b
 * varchar)` may be one field named `a integer, b`; a read that casts to
 * this text fails on such a row rather than renaming its fields.
 */
export function typeText(t: TrinoType): string {
   switch (t.kind) {
      case "array":
         return `array(${typeText(t.element)})`;
      case "map":
         return `map(${typeText(t.key)}, ${typeText(t.value)})`;
      case "row":
         return `row(${t.fields
            .map((f) => `${q(f.name ?? "")} ${typeText(f.type)}`)
            .join(", ")})`;
      default:
         return t.text;
   }
}

const isRow = (t: TrinoType) => t.kind === "row";

/** `x`, of type `t`, with every `timestamp with time zone` in it moved to UTC; the type is unchanged. */
function inUtc(x: string, t: TrinoType, v: () => string): string {
   // A row is rebuilt from its fields by name, at any depth, so a field the
   // origin moved since the describe is read as itself, never relabelled by
   // the positional cast; a field it renamed fails the read.
   if (!holds(t, zoned) && !holds(t, isRow)) return x;
   switch (t.kind) {
      case "array": {
         const e = v();
         return `transform(${x}, ${e} -> ${inUtc(e, t.element, v)})`;
      }
      case "row":
         return `CASE WHEN ${x} IS NULL THEN NULL ELSE CAST(ROW(${t.fields
            .map((f) => inUtc(`${x}.${q(f.name ?? "")}`, f.type, v))
            .join(", ")}) AS ${typeText(t)}) END`;
      default:
         return `(${x} AT TIME ZONE 'UTC')`;
   }
}

/** A predicate true when `x`, of type `t`, holds a value with a digit past the microsecond. */
function pastMicroseconds(x: string, t: TrinoType, v: () => string): string {
   switch (t.kind) {
      case "array": {
         const e = v();
         return `any_match(${x}, ${e} -> ${pastMicroseconds(e, t.element, v)})`;
      }
      case "row":
         return `(${t.fields
            .filter((f) => holds(f.type, finer))
            .map((f) => pastMicroseconds(`${x}.${q(f.name ?? "")}`, f.type, v))
            .join(" OR ")})`;
      default: {
         if (t.kind !== "named") return "false";
         const micro = t.name.replace(/^(timestamp|time)/, "$1(6)");
         return `${x} <> CAST(${x} AS ${micro})`;
      }
   }
}

/** The text of the first value with a digit past the microsecond in `x`, of type `t`. */
function pastMicrosecondsValue(
   x: string,
   t: TrinoType,
   v: () => string,
): string {
   switch (t.kind) {
      case "array": {
         const e = v();
         return pastMicrosecondsValue(
            `element_at(filter(${x}, ${e} -> ${pastMicroseconds(e, t.element, v)}), 1)`,
            t.element,
            v,
         );
      }
      case "row": {
         const candidates = t.fields
            .filter((f) => holds(f.type, finer))
            .map((f) => {
               const member = `${x}.${q(f.name ?? "")}`;
               return `CASE WHEN ${pastMicroseconds(member, f.type, v)} THEN ${pastMicrosecondsValue(member, f.type, v)} END`;
            });
         // Trino's coalesce takes two arguments or more.
         return candidates.length === 1
            ? candidates[0]
            : `coalesce(${candidates.join(", ")})`;
      }
      default:
         return `CAST(${x} AS varchar)`;
   }
}

/**
 * The staged read of `planned` from Trino, over its columns as Trino
 * described them at build (`described`, each with its `originType`).
 */
export function trinoOriginRead(
   planned: PlannedExtract,
   described: readonly ExtractDescribedColumn[] = [],
): {
   wrap(sql: string): string;
   checks: string[];
   witnesses?: Record<string, string>;
   findings(row: Record<string, unknown>): ExtractFinding[];
} {
   const v = lambdaVars();
   const typed = described.map((c) => ({
      name: c.name,
      originType: c.originType,
      type: parseTrinoType(c.originType),
   }));
   const taken = new Set(typed.map((c) => c.name));
   const fresh = (name: string) => {
      let out = name;
      while (taken.has(out)) out = `_${out}`;
      taken.add(out);
      return out;
   };
   const checks: {
      check: string;
      witness: string;
      column: (typeof typed)[number];
   }[] = [];
   for (const c of typed) {
      if (!holds(c.type, finer)) continue;
      const i = checks.length;
      checks.push({
         check: fresh(`__publisher_sub_us_${i}`),
         witness: fresh(`__publisher_sub_us_value_${i}`),
         column: c,
      });
   }
   if (typed.length === 0) {
      return { wrap: (sql) => sql, checks: [], findings: () => [] };
   }
   const projected = typed.map((c) => {
      const x = `__o.${q(c.name)}`;
      const value = inUtc(x, c.type, v);
      // A row is read as the type described, by position, its fields named
      // as the describe read them.
      if (!holds(c.type, isRow)) return `${value} AS ${q(c.name)}`;
      // The positional cast of the column as it is checks its shape against
      // the described type, so a field added or dropped since the describe
      // fails the read (Trino refuses a row cast of another field count),
      // while the value itself is rebuilt by name.
      const t = typeText(c.type);
      return `CASE WHEN CAST(${x} AS ${t}) IS NULL THEN NULL ELSE CAST(${value} AS ${t}) END AS ${q(c.name)}`;
   });
   // Each check is 0 on a row holding a digit past the microsecond, 1
   // otherwise; its witness is the first such value's text on that row.
   const checked = checks.flatMap(({ check, witness, column }) => {
      const x = `__o.${q(column.name)}`;
      const past = pastMicroseconds(x, column.type, v);
      return [
         `CASE WHEN ${past} THEN 0 ELSE 1 END AS ${q(check)}`,
         `CASE WHEN ${past} THEN ${pastMicrosecondsValue(x, column.type, v)} END AS ${q(witness)}`,
      ];
   });
   const label = planned.label ?? planned.queryName;
   const target = extractTargetFormOf(planned);
   return {
      wrap: (sql) =>
         `SELECT ${[...projected, ...checked].join(", ")} ${fromSubselect(sql, "__o")}`,
      checks: checks.map((c) => c.check),
      witnesses: Object.fromEntries(checks.map((c) => [c.check, c.witness])),
      findings: (row) =>
         checks
            // A check's least value is NULL when no row was read.
            .filter(({ check }) => {
               const value = row[check];
               return (
                  value !== null && value !== undefined && Number(value) === 0
               );
            })
            .map(({ witness, column }): ExtractFinding => {
               const top = column.type.kind === "named";
               const micro =
                  column.type.kind === "named"
                     ? column.type.name.replace(/^(timestamp|time)/, "$1(6)")
                     : "";
               return {
                  code: "extract-precision-lost",
                  severity: "error",
                  location: {
                     file: planned.modelPath,
                     line: planned.line,
                     ...target,
                     column: column.name,
                  },
                  message: `${label}.${column.name} holds ${String(row[witness])} on ${planned.originConnection}, a ${column.originType} with a digit past the microsecond; the extract stores timestamps to the microsecond`,
                  why: "an extract must hold every value exactly, and its timestamps hold microseconds",
                  fix: top
                     ? [
                          {
                             requiresConfirmation: true,
                             note: "rounds to the microsecond at the origin",
                             edits: [
                                {
                                   kind: "set_query_column",
                                   ...target,
                                   column: column.name,
                                   expression: `${castHead(identifier(column.name))}::"${micro}"`,
                                },
                             ],
                          },
                       ]
                     : [],
               };
            }),
   };
}
