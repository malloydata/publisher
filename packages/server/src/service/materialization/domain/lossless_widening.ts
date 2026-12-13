// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a column may move from one type to another without changing any
 * value it holds: the one rule for it. A keyed load judges an object's type
 * against its table's by it (run/storage_table_load.ts), and an incremental
 * refresh judges a delta's column types against its stored table's
 * ({@link widenedColumns}). No I/O.
 *
 * The two callers read type spellings differently, as each did before they
 * shared this rule: a keyed load reads every spelling below, and a delta only
 * the number spellings Postgres and DuckDB report ({@link deltaNumberType}).
 */

import { diffColumns } from "./column_diff";

/** A stored type, parsed as far as {@link losslessWidening} compares one. */
type ParsedType =
   | { kind: "int"; rank: number; unsigned: boolean }
   | { kind: "decimal"; precision: number; scale: number }
   | { kind: "float"; rank: number }
   | { kind: "text"; length: number }
   /** Fixed-length, blank-padded text (`character(n)`, `bpchar`). */
   | { kind: "char"; length: number }
   | { kind: "other"; spelling: string };

/** Each integer's width, by its spellings, with the decimal digits it holds. */
const INTEGER_WIDTHS: Record<string, { rank: number; unsigned: boolean }> = {
   tinyint: { rank: 1, unsigned: false },
   int1: { rank: 1, unsigned: false },
   smallint: { rank: 2, unsigned: false },
   int2: { rank: 2, unsigned: false },
   short: { rank: 2, unsigned: false },
   integer: { rank: 3, unsigned: false },
   int: { rank: 3, unsigned: false },
   int4: { rank: 3, unsigned: false },
   signed: { rank: 3, unsigned: false },
   bigint: { rank: 4, unsigned: false },
   int8: { rank: 4, unsigned: false },
   int64: { rank: 4, unsigned: false },
   long: { rank: 4, unsigned: false },
   hugeint: { rank: 5, unsigned: false },
   int128: { rank: 5, unsigned: false },
   utinyint: { rank: 1, unsigned: true },
   usmallint: { rank: 2, unsigned: true },
   uinteger: { rank: 3, unsigned: true },
   ubigint: { rank: 4, unsigned: true },
   uhugeint: { rank: 5, unsigned: true },
};

/** The decimal digits each integer width holds in full, by rank; only UBIGINT's maximum has one more than BIGINT's. */
const INTEGER_DIGITS = {
   signed: [0, 3, 5, 10, 19, 39],
   unsigned: [0, 3, 5, 10, 20, 39],
};

/** The digits a decimal holds left of its point: every one, when unconstrained. */
function integerDigits(d: { precision: number; scale: number }): number {
   return d.precision === Infinity ? Infinity : d.precision - d.scale;
}

function parsedType(type: string): ParsedType {
   const t = type.trim().replace(/\s+/g, " ").toLowerCase();
   const width = INTEGER_WIDTHS[t];
   if (width) return { kind: "int", ...width };
   const decimal =
      /^(decimal|numeric|number|dec)\s*(?:\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\))?$/.exec(
         t,
      );
   if (decimal) {
      if (decimal[2] === undefined) {
         // Unconstrained: Postgres's `numeric` holds any value exactly;
         // Snowflake's `NUMBER` is NUMBER(38,0).
         return decimal[1] === "number"
            ? { kind: "decimal", precision: 38, scale: 0 }
            : { kind: "decimal", precision: Infinity, scale: Infinity };
      }
      return {
         kind: "decimal",
         precision: Number(decimal[2]),
         scale: Number(decimal[3] ?? 0),
      };
   }
   if (t === "bignumeric") return { kind: "decimal", precision: 76, scale: 38 };
   if (/^(real|float4|float)$/.test(t)) return { kind: "float", rank: 1 };
   if (/^(double|double precision|float8|float64)$/.test(t)) {
      return { kind: "float", rank: 2 };
   }
   // Fixed-length text pads with blanks, so a move to or from it adds or
   // strips them ('ab' against 'ab '): a kind apart from varying text.
   const fixed = /^(bpchar|char|character)\s*(?:\((\d+)\))?$/.exec(t);
   if (fixed) {
      return {
         kind: "char",
         length: fixed[2] !== undefined ? Number(fixed[2]) : Infinity,
      };
   }
   const text =
      /^(varchar|text|string|character varying|char varying|nvarchar)\s*(?:\((\d+)\))?$/.exec(
         t,
      );
   if (text) {
      return {
         kind: "text",
         length: text[2] !== undefined ? Number(text[2]) : Infinity,
      };
   }
   return { kind: "other", spelling: t };
}

/**
 * The number spellings an incremental delta's check judges: the integer,
 * binary float and decimal types of Postgres and DuckDB, as Postgres's
 * `information_schema` and `regtype` and DuckDB's `duckdb_columns()` and
 * `DESCRIBE` spell them. Any other spelling is not judged.
 */
const DELTA_INTEGERS = new Set([
   "tinyint",
   "int1",
   "smallint",
   "int2",
   "integer",
   "int",
   "int4",
   "bigint",
   "int8",
   "hugeint",
   "int128",
   "utinyint",
   "usmallint",
   "uinteger",
   "ubigint",
   "uhugeint",
]);
const DELTA_FLOATS: Record<string, 1 | 2> = {
   real: 1,
   float: 1,
   float4: 1,
   double: 2,
   "double precision": 2,
   float8: 2,
};

/** `type` as a delta's check reads it, or `other` when it is not judged. */
function deltaNumberType(type: string): ParsedType {
   const t = type.trim().toLowerCase();
   if (DELTA_INTEGERS.has(t)) return { kind: "int", ...INTEGER_WIDTHS[t] };
   const float = DELTA_FLOATS[t];
   if (float) return { kind: "float", rank: float };
   if (t === "numeric" || t === "decimal") {
      return { kind: "decimal", precision: Infinity, scale: Infinity };
   }
   const m = /^(?:numeric|decimal)\s*\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\)$/.exec(t);
   if (m) {
      return {
         kind: "decimal",
         precision: Number(m[1]),
         scale: Number(m[2] ?? 0),
      };
   }
   return { kind: "other", spelling: t };
}

/**
 * Whether a column moved from `built` to `now` holds every value it held
 * exactly as before: the same type, or a widening that loses nothing (a
 * wider integer, a decimal with no fewer integer or fraction digits, an
 * integer into a decimal or float that holds all its digits, FLOAT to DOUBLE,
 * a longer varying text). A move between fixed-length text (`character(n)`)
 * and varying text, or between two fixed lengths, adds or strips padding, so
 * it is never one. Anything else inside a family may have rounded or cut a
 * value, so it is never read as is.
 */
export function losslessWidening(built: string, now: string): boolean {
   return widens(parsedType(built), parsedType(now));
}

/**
 * Whether `built` is an integer type and `now` a floating-point one: each
 * value holds, but a sum over the float column rounds once it passes 2^53,
 * where the integer column's is exact, so a table served over it can answer
 * an aggregate differently from live.
 */
export function integerReadAsFloat(built: string, now: string): boolean {
   return parsedType(built).kind === "int" && parsedType(now).kind === "float";
}

/** {@link losslessWidening} over parsed types. */
function widens(from: ParsedType, to: ParsedType): boolean {
   if (from.kind === "int") {
      if (to.kind === "int") {
         return from.unsigned
            ? to.rank > from.rank || (to.unsigned && to.rank === from.rank)
            : !to.unsigned && to.rank >= from.rank;
      }
      if (to.kind === "decimal") {
         return (
            integerDigits(to) >=
            INTEGER_DIGITS[from.unsigned ? "unsigned" : "signed"][from.rank]
         );
      }
      // A DOUBLE holds every 32-bit integer exactly; a FLOAT every 16-bit one.
      if (to.kind === "float") return from.rank <= to.rank + 1;
      return false;
   }
   if (from.kind === "decimal") {
      return (
         to.kind === "decimal" &&
         to.scale >= from.scale &&
         integerDigits(to) >= integerDigits(from)
      );
   }
   if (from.kind === "float") {
      return to.kind === "float" && to.rank >= from.rank;
   }
   if (from.kind === "text") {
      return to.kind === "text" && to.length >= from.length;
   }
   // Another length pads differently; varying text holds no padding.
   if (from.kind === "char") {
      return to.kind === "char" && to.length === from.length;
   }
   return to.kind === "other" && to.spelling === from.spelling;
}

/**
 * Each column whose stored type does not hold its delta type losslessly
 * ({@link losslessWidening}), as `"name" (stored → delta)` text for a seed's
 * reason, or an empty list.
 *
 * Malloy reads an INTEGER and a BIGINT, a FLOAT and a DOUBLE, all as
 * `number`, so an upstream column widened after a table was built changes
 * nothing the plan sees. A delta then writes the wider values into the
 * narrower stored column: a BIGINT past 2^31 fails the delta on every run,
 * and a DOUBLE is rounded into a FLOAT with no error, a wrong answer. Such a
 * column makes the planner rebuild the table in full instead
 * (`shape_mismatch`).
 *
 * Only numbers are judged ({@link deltaNumberType}): a pair either side of
 * which is not one (two strings, a timestamp, an unknown spelling) is left
 * to the delta, as are columns either side lacks and two spellings of one
 * type.
 */
export function widenedColumns(
   stored: ReadonlyMap<string, string>,
   delta: ReadonlyMap<string, string>,
): string[] {
   return movedColumns(stored, delta, (storedType, deltaType) => {
      const s = deltaNumberType(storedType);
      const d = deltaNumberType(deltaType);
      return isNumber(s) && isNumber(d) && !widens(d, s);
   });
}

/**
 * Each column whose type the delta reads otherwise than the table stores it
 * (widened, narrowed, or another type altogether), as `"<column>" (<stored>
 * → <delta>)`, or an empty list. A delta into a column of another type
 * would change its values to fit, so the table is rebuilt in full at the
 * source's types (`shape_mismatch`), as an extract's delta is.
 *
 * Two spellings of one type are the same type: case and whitespace aside,
 * and two number spellings that parse alike. A spelling the catalog gives
 * for no one type (Postgres `information_schema`'s `ARRAY` and
 * `USER-DEFINED`) is left to the delta, as are columns either side lacks.
 */
export function changedColumns(
   stored: ReadonlyMap<string, string>,
   delta: ReadonlyMap<string, string>,
): string[] {
   return movedColumns(stored, delta, (storedType, deltaType) => {
      if ([storedType, deltaType].some((t) => UNJUDGED.has(t.trim()))) {
         return false;
      }
      const s = deltaNumberType(storedType);
      const d = deltaNumberType(deltaType);
      return !(isNumber(s) && isNumber(d) && widens(d, s) && widens(s, d));
   });
}

/**
 * Each column of `delta` the stored table has, spelled otherwise, that
 * `moved` judges, as `"<column>" (<stored> → <delta>)`, in delta order.
 */
function movedColumns(
   stored: ReadonlyMap<string, string>,
   delta: ReadonlyMap<string, string>,
   moved: (storedType: string, deltaType: string) => boolean,
): string[] {
   const typed = (m: ReadonlyMap<string, string>) =>
      [...m].map(([name, type]) => ({ name, type }));
   const judge = (d: { type: string }, s: { type: string }) =>
      sameSpelling(s.type, d.type) || !moved(s.type, d.type)
         ? undefined
         : "moved";
   return diffColumns(typed(delta), typed(stored), judge, "exact").flatMap(
      (e) =>
         e.kind === "gone"
            ? []
            : [
                 `"${e.captured.name}" (${e.observed.type} → ${e.captured.type})`,
              ],
   );
}

/** Catalog spellings that name no one type. */
const UNJUDGED = new Set(["ARRAY", "USER-DEFINED"]);

/** Whether two spellings name one type, case and whitespace aside. */
function sameSpelling(a: string, b: string): boolean {
   const norm = (t: string) => t.trim().toLowerCase().replace(/\s+/g, "");
   return norm(a) === norm(b);
}

/** Whether `type` is an integer, float or decimal type. */
function isNumber({ kind }: ParsedType): boolean {
   return kind === "int" || kind === "float" || kind === "decimal";
}
