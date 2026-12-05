// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's build read from a Trino origin, staged
 * (extracts/staged_origin_read.ts): the SQL the coordinator runs, and the
 * rows it streams.
 *
 * - **The SQL** ({@link trinoOriginRead}) wraps the extract's SQL, or its
 *   delta, keeping every column's name and type. Two things change: a `timestamp with time zone`, at any depth, is
 *   moved to UTC (`AT TIME ZONE 'UTC'`), the same instant, since the
 *   protocol writes a value in its own zone, which can be a region whose
 *   wall clock repeats an hour; and a check column is added per column
 *   holding a `timestamp(p)`, `timestamp(p) with time zone` or `time(p)`
 *   with p past 6, the first value with a digit past the microsecond as
 *   text, which fails the build `extract-precision-lost` before it commits.
 * - **The rows** ({@link trinoRowStream}) come from the extract's own
 *   session (trino_session.ts), pinned to UTC, page by page as they arrive,
 *   every number as its source text, each `row` (written by position) as an
 *   object of its field names. Every scalar then reaches the staged file as
 *   text DuckDB reads exactly into the described type: decimals and
 *   timestamps already are text, and a `bigint` past 2^53 stays exact.
 */

import type { Connection } from "@malloydata/malloy";
import type { components } from "../../api";
import { quoteIdentifier } from "../quoting";
import { extractTargetFormOf } from "../materialization/domain/extract_generation";
import type { PlannedExtract } from "../materialization/domain/extract_generation";
import { type ExtractOriginRead, fromSubselect } from "../materialization";
import { castFix, targetText } from "./extract_findings";
import { castHead, type ExtractDescribedColumn } from "./extract_types";
import {
   parseTrinoType,
   type TrinoType,
   trinoSessionOfConnection,
} from "./trino_describe";
import {
   type TrinoTypeSignature,
   trinoPages,
   trinoSessionOf,
} from "./trino_session";

type ApiConnection = components["schemas"]["Connection"];
type ExtractFinding = components["schemas"]["ExtractFinding"];

const q = (name: string) => quoteIdentifier(name, "trino");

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
   if (!holds(t, zoned)) return x;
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
      case "row":
         return `coalesce(${t.fields
            .filter((f) => holds(f.type, finer))
            .map((f) => {
               const member = `${x}.${q(f.name ?? "")}`;
               return `CASE WHEN ${pastMicroseconds(member, f.type, v)} THEN ${pastMicrosecondsValue(member, f.type, v)} END`;
            })
            .join(", ")})`;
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
): ExtractOriginRead {
   const v = lambdaVars();
   const typed = described.map((c) => ({
      name: c.name,
      originType: c.originType,
      type: parseTrinoType(c.originType),
   }));
   const taken = new Set(typed.map((c) => c.name));
   const checks: { check: string; column: (typeof typed)[number] }[] = [];
   for (const c of typed) {
      if (!holds(c.type, finer)) continue;
      let check = `__publisher_sub_us_${checks.length}`;
      while (taken.has(check)) check = `_${check}`;
      taken.add(check);
      checks.push({ check, column: c });
   }
   if (typed.length === 0) {
      return { wrap: (sql) => sql, checks: [], findings: () => [] };
   }
   const projected = typed.map((c) => {
      const x = `__o.${q(c.name)}`;
      const value = inUtc(x, c.type, v);
      // A row is read as the type described, by position, its fields named
      // as the describe read them.
      return `${holds(c.type, isRow) ? `CAST(${value} AS ${typeText(c.type)})` : value} AS ${q(c.name)}`;
   });
   const checked = checks.map(({ check, column }) => {
      const x = `__o.${q(column.name)}`;
      return `CASE WHEN ${pastMicroseconds(x, column.type, v)} THEN ${pastMicrosecondsValue(x, column.type, v)} END AS ${q(check)}`;
   });
   const where = `${targetText(extractTargetFormOf(planned))}.`;
   const target = extractTargetFormOf(planned);
   return {
      wrap: (sql) =>
         `SELECT ${[...projected, ...checked].join(", ")} ${fromSubselect(sql, "__o")}`,
      checks: checks.map((c) => c.check),
      findings: (row) =>
         checks
            .filter(
               ({ check }) => row[check] !== null && row[check] !== undefined,
            )
            .map(({ check, column }): ExtractFinding => {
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
                  message: `${where}${column.name} holds ${String(row[check])} on ${planned.originConnection}, a ${column.originType} with a digit past the microsecond; the extract stores timestamps to the microsecond`,
                  why: "an extract must hold every value exactly, and its timestamps hold microseconds",
                  fix: top
                     ? [
                          {
                             ...castFix(
                                target,
                                column.name,
                                `${castHead(column.name)}::"${micro}"`,
                                true,
                                "rounds to the microsecond at the origin",
                             ),
                          } as ExtractFinding["fix"][number],
                       ]
                     : [],
               };
            }),
   };
}

/**
 * `value`, of the type `sig` describes as the protocol writes it, with each
 * `row` (written by position) an object of its field names; throws for a
 * row whose field has no name.
 */
export function namedValue(value: unknown, sig: TrinoTypeSignature): unknown {
   if (value === null || value === undefined) return null;
   const args = sig.arguments ?? [];
   switch (sig.rawType) {
      case "array": {
         const element = args[0]?.value as TrinoTypeSignature;
         return Array.isArray(value)
            ? value.map((e) => namedValue(e, element))
            : value;
      }
      case "row": {
         if (!Array.isArray(value)) return value;
         const out: Record<string, unknown> = {};
         args.forEach((a, i) => {
            const field = a.value as {
               fieldName?: { name?: string };
               typeSignature: TrinoTypeSignature;
            };
            const name = field.fieldName?.name;
            if (name === undefined) {
               throw new Error("Trino answered a row field with no name");
            }
            out[name] = namedValue(value[i], field.typeSignature);
         });
         return out;
      }
      default:
         return value;
   }
}

/**
 * The rows of `sql` on a Trino origin, from the extract's own session
 * (`config`, else the configuration `connection` was resolved from), each
 * an object of its column names, as they arrive.
 */
export async function* trinoRowStream(
   connection: Connection,
   config: ApiConnection | undefined,
   sql: string,
   signal?: AbortSignal,
): AsyncGenerator<Record<string, unknown>> {
   const session =
      config !== undefined
         ? trinoSessionOf(config)
         : trinoSessionOfConnection(connection);
   let columns: { name: string; sig: TrinoTypeSignature }[] | undefined;
   for await (const page of trinoPages(session, sql, {
      ...(signal ? { signal } : {}),
   })) {
      if (columns === undefined && page.columns) {
         columns = page.columns.map((c) => {
            if (c.typeSignature === undefined) {
               throw new Error(
                  `Trino described ${c.name} with no type signature`,
               );
            }
            return { name: c.name, sig: c.typeSignature };
         });
      }
      for (const row of page.rows) {
         if (columns === undefined) {
            throw new Error("Trino answered rows before their columns");
         }
         const out: Record<string, unknown> = {};
         columns.forEach((c, i) => {
            out[c.name] = namedValue(row[i], c.sig);
         });
         yield out;
      }
   }
}
