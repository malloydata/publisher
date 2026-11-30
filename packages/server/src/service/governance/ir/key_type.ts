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
 * record one. `unsupported`: the joined column's type is not a scalar key
 * type (or is not recorded). `different`: the sides differ, or a type or
 * width either needs is not recorded (`proven` false), so they cannot be
 * shown to agree.
 */
export function keyTypeProblem(
   joined: KeyType | undefined,
   joining: KeyType | undefined,
):
   | { problem: "unsupported" }
   | { problem: "different"; proven: boolean }
   | undefined {
   if (!joined || !SCALAR_KEY_TYPES.has(joined.type)) {
      return { problem: "unsupported" };
   }
   const known = (t: KeyType | undefined): t is KeyType =>
      t !== undefined && (t.type !== "number" || t.numberType !== undefined);
   if (!known(joined) || !known(joining)) {
      return { problem: "different", proven: false };
   }
   if (
      joined.type !== joining.type ||
      joined.numberType !== joining.numberType ||
      (joined.rawType !== undefined &&
         joining.rawType !== undefined &&
         joined.rawType !== joining.rawType)
   ) {
      return { problem: "different", proven: true };
   }
   return undefined;
}

/** A key type as a message shows it: `number, bigint`, `string`, `sql native, UUID`. */
export function describeKeyType(t: KeyType): string {
   return [
      t.type,
      t.type === "number"
         ? (t.numberType ?? "of a width the model does not record")
         : undefined,
      t.rawType,
   ]
      .filter((p) => p !== undefined)
      .join(", ");
}
