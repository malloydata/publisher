// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The type each side of a join key's equality compares in, as the compiled
 * model records it, and whether the two provably compare in one type. A
 * check that groups the joined column proves one joined row per value of
 * that column in its own type; the join's `=` compares in that type only
 * when the other side has it too. Otherwise the warehouse converts one side
 * first (a bigint to a double, a decimal to a float), and two values the
 * grouping tells apart can equal one value of the other side.
 *
 * Read off compiler-set IR only, with no imports: bundled into the
 * package-load worker beside `source_graph.ts`.
 */

/** A key side's type: its Malloy type, number width and native type, where recorded. */
export interface KeyType {
   type: string;
   numberType?: string;
   rawType?: string;
}

/** One side of a key equality other than the joined column. */
export interface KeySide {
   /** How a message names it: a field of the joining source, a cast, or any other expression. */
   label: { field: string } | { cast: string } | { expression: true };
   /** Its type; undefined when the compiled model records none for it. */
   type: KeyType | undefined;
}

/**
 * The scalar Malloy types a key check is proven on (and a typed null can
 * take): every other type (json, sql native, a record, an array) is not.
 */
export const SCALAR_KEY_TYPES: ReadonlySet<string> = new Set([
   "string",
   "number",
   "boolean",
   "date",
   "timestamp",
   "timestamptz",
]);

/** The type a compiled field, or a type definition, records; undefined when it records none. */
export function recordedKeyType(record: unknown): KeyType | undefined {
   const r = record as
      | { type?: unknown; numberType?: unknown; rawType?: unknown }
      | undefined;
   if (typeof r?.type !== "string") return undefined;
   return {
      type: r.type,
      ...(typeof r.numberType === "string" ? { numberType: r.numberType } : {}),
      ...(typeof r.rawType === "string" ? { rawType: r.rawType } : {}),
   };
}

/**
 * The other side of a key equality, as a compiled expression: a plain field
 * of the joining source has its field's type (a dimension's included, as the
 * compiler typed it); a cast to a Malloy type (`ts::date`) has that type; any
 * other expression (a function, a literal, arithmetic, a cast to a native
 * type name) has none the condition records.
 */
export function joiningKeySide(
   expr: unknown,
   fieldOf: (name: string) => unknown,
): KeySide {
   const e = expr as
      | { node?: unknown; path?: unknown; dstType?: unknown }
      | undefined;
   if (
      e?.node === "field" &&
      Array.isArray(e.path) &&
      e.path.length === 1 &&
      typeof e.path[0] === "string"
   ) {
      const name = e.path[0];
      return { label: { field: name }, type: recordedKeyType(fieldOf(name)) };
   }
   if (e?.node === "cast" && e.dstType !== undefined) {
      const type = recordedKeyType(e.dstType);
      if (type) return { label: { cast: type.type }, type };
   }
   return { label: { expression: true }, type: undefined };
}

/**
 * Why a joined key column and the other side of its equality may not
 * compare in one type, or undefined when they provably do: the joined
 * column of a scalar key type, and the other side of the same Malloy type,
 * the same number width for a number, and the same native type where both
 * record one (a `float`, which may be any fractional type, only when both
 * record one native type); or two integers of one family ({@link exactIntegerWidening}),
 * an integer against a bigint, which compare exactly. `unsupported`: the joined column's type is not a scalar key
 * type (or is not recorded). `different`: the sides differ, or a type or
 * width either needs is not recorded (`proven` false), so they cannot be
 * shown to agree.
 */
export function keyTypeProblem(
   joined: KeyType | undefined,
   joining: KeyType | undefined,
):
   | { problem: "unsupported" }
   | {
        problem: "different";
        proven: boolean;
        /**
         * The number sides that record no width (a `::number` cast records
         * none), when that is why the two cannot be proven to agree.
         */
        noWidth?: ("joined" | "joining")[];
     }
   | undefined {
   if (!joined || !SCALAR_KEY_TYPES.has(joined.type)) {
      return { problem: "unsupported" };
   }
   const known = (t: KeyType | undefined): t is KeyType =>
      t !== undefined && (t.type !== "number" || t.numberType !== undefined);
   if (!known(joined) || !known(joining)) {
      const noWidth = (
         [
            ["joined", joined],
            ["joining", joining],
         ] as const
      )
         .filter(([, t]) => t?.type === "number" && t.numberType === undefined)
         .map(([side]) => side);
      return {
         problem: "different",
         proven: false,
         ...(noWidth.length > 0 ? { noWidth } : {}),
      };
   }
   if (joined.type !== joining.type) {
      return { problem: "different", proven: true };
   }
   if (joined.numberType === "float" && joining.numberType === "float") {
      // `float` is any fractional number: a double, a real, or a decimal
      // of any precision (DuckDB and Postgres record DECIMAL and NUMERIC so,
      // with no native type). Only one native type on both sides proves
      // the two compare without a conversion.
      return joined.rawType !== undefined && joined.rawType === joining.rawType
         ? undefined
         : { problem: "different", proven: false };
   }
   if (
      joined.numberType === joining.numberType &&
      (joined.rawType === undefined ||
         joining.rawType === undefined ||
         joined.rawType === joining.rawType)
   ) {
      return undefined;
   }
   return exactIntegerWidening(joined, joining)
      ? undefined
      : { problem: "different", proven: true };
}

/** The number widths whose values all convert to one another exactly. */
const INTEGER_WIDTHS: ReadonlySet<string> = new Set(["integer", "bigint"]);

/** A native type that holds a fraction or a scale: never an integer width. */
const FRACTIONAL_RAW_TYPE = /decimal|numeric|number|float|double|real/i;

/**
 * Whether two number key sides are integers of one family (a smallint, an
 * integer, a bigint): the narrower converts to the wider exactly, so one
 * value of either side equals one value of the other, as grouping the
 * joined column tells them apart. A float, or a decimal by its native
 * type, against any integer is not: the conversion can merge two values.
 */
function exactIntegerWidening(a: KeyType, b: KeyType): boolean {
   return [a, b].every(
      (t) =>
         t.type === "number" &&
         t.numberType !== undefined &&
         INTEGER_WIDTHS.has(t.numberType) &&
         !(t.rawType !== undefined && FRACTIONAL_RAW_TYPE.test(t.rawType)),
   );
}

/** A key type as a message shows it: `number, bigint`, `string`, `sql native, UUID`. */
export function describeKeyType(t: KeyType): string {
   return [
      t.type,
      t.type === "number"
         ? t.numberType === "float" && t.rawType === undefined
            ? "float or decimal"
            : (t.numberType ?? "of a width the model does not record")
         : undefined,
      t.rawType,
   ]
      .filter((p) => p !== undefined)
      .join(", ");
}

/**
 * The native type a key's cast names to record a bigint width, in the
 * dialect's own words, one its compiler reads back as a bigint: a cast to a
 * native type records the width, which `::number` never does. A bigint,
 * whatever the other side's integer width: an integer against a bigint
 * compares exactly, and a narrower cast could overflow a bigint-valued key.
 * MySQL's `CAST` names no integer type (`SIGNED` records none), so an exact
 * decimal of 20 digits, which its compiler reads as a bigint and which holds
 * every `BIGINT UNSIGNED` (a narrower one would clamp the largest, with only
 * a warning, so two keys could become one).
 */
export function nativeBigintCast(dialect: unknown): string {
   switch (dialect) {
      case "standardsql":
         return "INT64";
      case "postgres":
      case "trino":
      case "presto":
         return "bigint";
      case "mysql":
         return "DECIMAL(20,0)";
      default:
         return "BIGINT";
   }
}
