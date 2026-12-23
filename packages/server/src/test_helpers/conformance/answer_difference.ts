// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where a stored answer differs from live, the one comparison module of the
 * package-case runner (`package_runner.ts`) and its three reporters:
 *
 * - {@link rowDifference}, R4's comparison: rows paired as a multiset, each
 *   value within a float tolerance, and held to the ordering their query
 *   states for the top level and every nest ({@link withOrdering}), so only
 *   rows that tie on every sort key may come back in either order. The R4
 *   harness, the conformance fixture and the golden capture read it.
 * - {@link strictRowDifference} and {@link strictFieldDifference}, the v1
 *   cutover's conformance runner's (`v1_cutover_runner.ts`): rows as a
 *   multiset, strings exactly, and result metadata field by field (name,
 *   type and annotations), with two differences every stored read has set
 *   aside, as the conformance fixture tolerates them: a number's integer or
 *   decimal subtype (known limitation 12, accepted for the cutover) and the
 *   `#(malloy)` drill annotations. A difference is described by its place (a
 *   row index and column, a field and key), never by a value.
 *
 * Both pair unordered rows by {@link unpairedRow}, so float noise within the
 * tolerance never decides which rows are compared.
 */

/** Relative tolerance for floats, as R4 states it. */
const FLOAT_TOLERANCE = 1e-9;

/** A result row, as `compactResult` carries it. */
export type Row = Record<string, unknown>;

/** How a comparison reads two values: R4's rules, or the strict ones. */
interface Rules {
   /** A value in the form it is compared in. */
   normalize(value: unknown): unknown;
   /** Two normalized numbers or bigints equal. */
   numbersEqual(x: number | bigint, y: number | bigint): boolean;
}

/**
 * A value in a form that compares exactly: a date as text. A string stays a
 * string, so `"007"` and `"7"` differ.
 */
function normalize(value: unknown): unknown {
   if (value instanceof Date) return value.toISOString();
   if (Array.isArray(value)) return value.map(normalize);
   if (isRecord(value)) {
      return Object.fromEntries(
         Object.entries(value).map(([k, v]) => [k, normalize(v)]),
      );
   }
   return value;
}

/**
 * Equal numbers. They compare exactly, except when either is a non-integer
 * number: two plans may sum floats in another order, which can differ in the
 * last bits and even land one side on an integer (`1` against
 * `0.9999999999999999`), so they are equal within a relative tolerance. Two
 * integers, or a bigint, never are. A bigint equals a number only when the
 * number is that integer exactly.
 */
function strictNumbersEqual(a: number | bigint, b: number | bigint): boolean {
   if (typeof a === "bigint" || typeof b === "bigint") {
      const exact = (v: number | bigint) =>
         typeof v === "bigint" || Number.isSafeInteger(v)
            ? String(v)
            : undefined;
      const x = exact(a);
      return x !== undefined && x === exact(b);
   }
   if (a === b || (Number.isNaN(a) && Number.isNaN(b))) return true;
   if (Number.isInteger(a) && Number.isInteger(b)) return false;
   return withinTolerance(a, b);
}

/**
 * Within the relative float tolerance, floored at 1. An infinity is within it
 * of nothing: its scale would make every number equal to it.
 */
function withinTolerance(x: number, y: number): boolean {
   if (!Number.isFinite(x) || !Number.isFinite(y)) return false;
   const scale = Math.max(Math.abs(x), Math.abs(y), 1);
   return Math.abs(x - y) <= FLOAT_TOLERANCE * scale;
}

const STRICT: Rules = { normalize, numbersEqual: strictNumbersEqual };

/**
 * Where two row sets differ (ignoring the top level's order), or undefined
 * when they match. A nest is held to its own ordering, when the rows were
 * recorded with one ({@link withOrdering}), else compared in order.
 */
export function strictRowDifference(
   a: readonly Record<string, unknown>[],
   b: readonly Record<string, unknown>[],
): string | undefined {
   const known = orderings.get(a) ?? orderings.get(b);
   return rowsDifference(
      a,
      b,
      { orderBy: [], nests: known?.nests ?? {} },
      STRICT,
   )?.place;
}

/**
 * A type with every number's `subtype` set aside, nested fields included, and
 * a nested field's annotations without the reference ids minted per compile.
 */
function withoutSubtype(type: unknown, depth = 0): unknown {
   if (typeof type === "string") {
      return type.replace(/reference_id = "[^"]*"/g, "");
   }
   if (depth > 32 || type === null || typeof type !== "object") return type;
   if (Array.isArray(type))
      return type.map((t) => withoutSubtype(t, depth + 1));
   return Object.fromEntries(
      Object.entries(type as Record<string, unknown>)
         .filter(([k]) => k !== "subtype")
         .map(([k, v]) => [k, withoutSubtype(v, depth + 1)]),
   );
}

function notesOf(field: unknown): string[] {
   const annotations =
      (field as { annotations?: { value?: unknown }[] })?.annotations ?? [];
   return annotations
      .map((a) =>
         String(a?.value ?? "")
            .trim()
            // A reference id is minted per compile.
            .replace(/reference_id = "[^"]*"/g, ""),
      )
      .filter((n) => !n.startsWith("#(malloy)"));
}

/** Where two result schemas differ, or undefined when they match. */
export function strictFieldDifference(
   a: readonly unknown[],
   b: readonly unknown[],
): string | undefined {
   const name = (f: unknown) => String((f as { name?: unknown })?.name);
   if (a.length !== b.length) {
      return `fields ${a.map(name).join(",")} against ${b.map(name).join(",")}`;
   }
   for (let i = 0; i < a.length; i++) {
      if (name(a[i]) !== name(b[i])) return `field ${i} name`;
      const ta = withoutSubtype((a[i] as { type?: unknown })?.type);
      const tb = withoutSubtype((b[i] as { type?: unknown })?.type);
      if (JSON.stringify(ta) !== JSON.stringify(tb)) {
         return `${name(a[i])}.type`;
      }
      if (JSON.stringify(notesOf(a[i])) !== JSON.stringify(notesOf(b[i]))) {
         return `${name(a[i])}.annotations`;
      }
   }
   return undefined;
}

/**
 * How a query orders its rows, and each of its nests' rows, as its compiled
 * result shape states it. Malloy orders every nest: by its `order_by`, else by
 * its default (the first aggregate descending, and so on), so the order of a
 * nest is part of its answer, the same as its values.
 */
export interface RowOrdering {
   /** The output fields the rows are sorted by, in order; empty when unordered. */
   orderBy: { field: string; dir: "asc" | "desc" }[];
   /** Each nested result's own ordering, by its output name. */
   nests: Record<string, RowOrdering>;
}

/** The ordering each run's rows were answered under, by the rows array. */
const orderings = new WeakMap<readonly Row[], RowOrdering>();

/** Record the ordering `rows` were answered under, for {@link rowDifference}. */
export function withOrdering(rows: Row[], ordering?: RowOrdering): Row[] {
   if (ordering) orderings.set(rows, ordering);
   return rows;
}

export interface ResultStructShape {
   fields?: ResultFieldShape[];
   resultMetadata?: {
      orderBy?: { field: string | number; dir?: "asc" | "desc" }[];
   };
}
interface ResultFieldShape extends ResultStructShape {
   name: string;
   as?: string;
}

/** A compiled result struct's ordering, and its nests', from Malloy's result metadata. */
export function orderingOfStruct(struct: ResultStructShape): RowOrdering {
   const fields = struct.fields ?? [];
   const orderBy = (struct.resultMetadata?.orderBy ?? []).flatMap((o) => {
      const field =
         typeof o.field === "number"
            ? (fields[o.field - 1]?.as ?? fields[o.field - 1]?.name)
            : o.field;
      return field ? [{ field, dir: o.dir ?? "asc" }] : [];
   });
   const nests: Record<string, RowOrdering> = {};
   for (const f of fields) {
      if (Array.isArray(f.fields)) nests[f.as ?? f.name] = orderingOfStruct(f);
   }
   return { orderBy, nests };
}

/** A value in the form two runs are compared in. */
function normalizeValue(value: unknown): unknown {
   if (typeof value === "bigint") {
      // Past 2^53 a Number would round two different integers together.
      return value >= Number.MIN_SAFE_INTEGER &&
         value <= Number.MAX_SAFE_INTEGER
         ? Number(value)
         : value.toString();
   }
   if (value instanceof Date) return value.toISOString();
   if (
      typeof value === "string" &&
      /^-?\d+$/.test(value) &&
      value.length < 16
   ) {
      // DuckDB returns some integer aggregates as strings over raw SQL.
      return Number(value);
   }
   if (Array.isArray(value)) return value.map(normalizeValue);
   if (isRecord(value)) {
      return Object.fromEntries(
         Object.entries(value).map(([k, v]) => [k, normalizeValue(v)]),
      );
   }
   return value;
}

function isRecord(value: unknown): value is Record<string, unknown> {
   return (
      typeof value === "object" &&
      value !== null &&
      !Array.isArray(value) &&
      !(value instanceof Date)
   );
}

/**
 * A row's text for pairing, each number written by `num`: object keys sorted,
 * and nested rows too, so two rows that differ only in how tied nested rows
 * came back write alike. Only the pairing uses it; nested rows' order is
 * judged against the nest's own ordering.
 */
function rowText(
   value: unknown,
   num: (value: number | bigint) => string,
): string {
   if (typeof value === "number" || typeof value === "bigint")
      return num(value);
   if (Array.isArray(value)) {
      const items = value.map((v) => rowText(v, num));
      return `[${(value.every(isRecord) ? items.sort() : items).join()}]`;
   }
   if (isRecord(value)) {
      const fields = Object.keys(value)
         .sort()
         .map((k) => `${JSON.stringify(k)}:${rowText(value[k], num)}`);
      return `{${fields.join()}}`;
   }
   return JSON.stringify(value) ?? "undefined";
}

/** A row's text as it stands, nested rows in their own order. */
function exactText(value: unknown): string {
   return JSON.stringify(value, (_key, v: unknown) =>
      isNumeric(v) ? `#${v}` : v,
   );
}

/** A number to 12 significant digits, an integer exactly: a first guess at its pair. */
function roundedNumber(value: number | bigint): string {
   return typeof value === "bigint" || Number.isSafeInteger(value)
      ? String(value)
      : String(Number(value.toPrecision(12)));
}

/**
 * R4's numbers: integers (counts, sums of integers) must match exactly; other
 * numbers within the relative float tolerance, floored at 1 so two values near
 * zero are compared absolutely. NaN matches NaN: DuckDB divides 0.0 by 0 as
 * NaN, which a ratio over a childless parent's sum and count is.
 */
function numbersEqual(x: number | bigint, y: number | bigint): boolean {
   // normalizeValue leaves no bigint.
   if (typeof x === "bigint" || typeof y === "bigint") return x === y;
   if (x === y || (Number.isNaN(x) && Number.isNaN(y))) return true;
   if (Number.isSafeInteger(x) && Number.isSafeInteger(y)) return false;
   return withinTolerance(x, y);
}

const R4: Rules = { normalize: normalizeValue, numbersEqual };

function isRows(value: unknown): value is Row[] {
   return Array.isArray(value) && value.every(isRecord);
}

function isNumeric(value: unknown): value is number | bigint {
   return typeof value === "number" || typeof value === "bigint";
}

/** Two normalized scalars, structs, or arrays (in order) equal. */
function normalizedEqual(x: unknown, y: unknown, rules: Rules): boolean {
   if (isNumeric(x) && isNumeric(y)) return rules.numbersEqual(x, y);
   if (Array.isArray(x) && Array.isArray(y)) {
      return (
         x.length === y.length &&
         x.every((v, i) => normalizedEqual(v, y[i], rules))
      );
   }
   if (isRecord(x) && isRecord(y)) {
      const keys = Object.keys(x).sort();
      return (
         JSON.stringify(keys) === JSON.stringify(Object.keys(y).sort()) &&
         keys.every((k) => normalizedEqual(x[k], y[k], rules))
      );
   }
   return x === y;
}

/**
 * The first row of `expected` that no pairing of the two sets can place, with
 * the rows of `actual` left over (each by its index); undefined when every row
 * pairs with one it equals. The sets have one length.
 *
 * Equality within a tolerance does not carry over (a = b and b = c, but not
 * a = c), so no sort by value pairs rows safely: noise in one column would
 * decide which rows meet. Rows are matched instead. Each takes a row that
 * rounds as it does, which settles nearly all; for one left over, the search
 * re-pairs earlier rows until it finds a place (an augmenting path), so rows
 * fail to pair only when no pairing exists.
 */
function unpairedRow(
   expected: readonly Row[],
   actual: readonly Row[],
   rules: Rules,
   equal: (expected: Row, actual: Row) => boolean,
): { row: number; left: number[] } | undefined {
   // Normalized, so two values the rules call equal write alike.
   const text = (row: Row, num: (value: number | bigint) => string) =>
      rowText(rules.normalize(row), num);
   const blank = () => "#";
   /** Rows by their text with every number blank: equal rows share it. */
   const alike = new Map<string, number[]>();
   const byRounded = new Map<string, number[]>();
   for (let j = actual.length - 1; j >= 0; j--) {
      push(alike, text(actual[j], blank), j);
      push(byRounded, text(actual[j], roundedNumber), j);
   }
   /** Each side's partner on the other, by index. */
   const pairOf = new Map<number, number>();
   const takenBy = new Map<number, number>();
   const unsettled: number[] = [];
   expected.forEach((row, i) => {
      const j = byRounded.get(text(row, roundedNumber))?.pop();
      if (j !== undefined && equal(row, actual[j])) {
         pairOf.set(i, j);
         takenBy.set(j, i);
      } else {
         unsettled.push(i);
      }
   });

   const place = (start: number): boolean => {
      const candidates = alike.get(text(expected[start], blank)) ?? [];
      /** The expected row that reached each actual row. */
      const reachedFrom = new Map<number, number>();
      /** Rows searched from, by exact text: a duplicate reaches nothing new. */
      const searched = new Set<string>();
      const queue = [start];
      for (const i of queue) {
         const exact = exactText(rules.normalize(expected[i]));
         if (searched.has(exact)) continue;
         searched.add(exact);
         for (const j of candidates) {
            if (reachedFrom.has(j) || !equal(expected[i], actual[j])) continue;
            reachedFrom.set(j, i);
            const holder = takenBy.get(j);
            if (holder !== undefined) {
               queue.push(holder);
               continue;
            }
            // Free: each row on the path takes the one it reached.
            for (let at: number | undefined = j; at !== undefined; ) {
               const row: number = reachedFrom.get(at)!;
               const before = pairOf.get(row);
               pairOf.set(row, at);
               takenBy.set(at, row);
               at = before;
            }
            return true;
         }
      }
      return false;
   };
   const row = unsettled.find((i) => !place(i));
   if (row === undefined) return undefined;
   return { row, left: [...actual.keys()].filter((j) => !takenBy.has(j)) };
}

function push<K>(map: Map<K, number[]>, key: K, value: number): void {
   const list = map.get(key);
   if (list) list.push(value);
   else map.set(key, [value]);
}

/** Where two row sets differ, and the two values there when it is one. */
interface Difference {
   place: string;
   values?: string;
}

/** Every column two rows differ in, and how; at most the first when `one`. */
function columnDifferences(
   expected: Row,
   actual: Row,
   ordering: RowOrdering | undefined,
   rules: Rules,
   one: boolean,
): Difference[] {
   const columns = Object.keys(expected).sort();
   const others = Object.keys(actual).sort();
   if (JSON.stringify(columns) !== JSON.stringify(others)) {
      return [
         {
            place: `columns differ: ${columns.join(",")} against ${others.join(",")}`,
         },
      ];
   }
   const out: Difference[] = [];
   for (const c of columns) {
      const x = expected[c];
      const y = actual[c];
      if (isRows(x) && isRows(y)) {
         const inner = rowsDifference(x, y, ordering?.nests[c], rules);
         if (inner) {
            out.push({ ...inner, place: `column ${c}: ${inner.place}` });
         }
      } else if (
         !normalizedEqual(rules.normalize(x), rules.normalize(y), rules)
      ) {
         out.push({ place: `column ${c}`, values: against(x, y, rules) });
      }
      if (one && out.length > 0) break;
   }
   return out;
}

function against(x: unknown, y: unknown, rules: Rules): string {
   const text = (v: unknown) => {
      const value = rules.normalize(v);
      // JSON writes an infinity and NaN as null.
      if (typeof value === "number") return String(value);
      return JSON.stringify(value, (_key, w: unknown) =>
         typeof w === "bigint" ? String(w) : w,
      );
   };
   return `${text(x)} against ${text(y)}`;
}

/**
 * The difference between two sets of rows, or undefined when they match.
 *
 * With an ordering that sorts by some fields, the rows must come back in that
 * order: row i's sort-key values must equal row i's on the other side, so the
 * only freedom left is among rows that tie on every sort key, whose order the
 * engine decides. Then, and unordered (an ordering that is empty), the rows
 * are compared as a set. Rows whose ordering is not known at all (a nest's)
 * are compared in order, the strict reading.
 */
function rowsDifference(
   expected: readonly Row[],
   actual: readonly Row[],
   ordering: RowOrdering | undefined,
   rules: Rules,
): Difference | undefined {
   if (expected.length !== actual.length) {
      return {
         place: `row counts differ: ${expected.length} against ${actual.length}`,
      };
   }
   const sortedBy = (ordering?.orderBy ?? []).filter(
      (o) =>
         expected.every((r) => o.field in r) &&
         actual.every((r) => o.field in r),
   );
   for (let i = 0; i < expected.length && sortedBy.length > 0; i++) {
      for (const { field } of sortedBy) {
         const x = expected[i][field];
         const y = actual[i][field];
         if (!normalizedEqual(rules.normalize(x), rules.normalize(y), rules)) {
            return {
               place: `row ${i} is out of order on ${field}`,
               values: against(x, y, rules),
            };
         }
      }
   }
   const differences = (x: Row, y: Row, one: boolean) =>
      columnDifferences(x, y, ordering, rules, one);
   const at = (row: number, d: Difference): Difference =>
      d.place.startsWith("columns differ")
         ? d
         : { ...d, place: `row ${row} ${d.place}` };
   if (ordering === undefined) {
      for (let i = 0; i < expected.length; i++) {
         const [first] = differences(expected[i], actual[i], true);
         if (first) return at(i, first);
      }
      return undefined;
   }
   const unpaired = unpairedRow(
      expected,
      actual,
      rules,
      (x, y) => differences(x, y, true).length === 0,
   );
   if (!unpaired) return undefined;
   // Told against the row left over that is nearest to it.
   const { row, left } = unpaired;
   const nearest = left
      .map((j) => differences(expected[row], actual[j], false))
      .reduce((best, d) => (d.length < best.length ? d : best));
   return at(row, nearest[0]);
}

/**
 * The difference between two row sets, or undefined when they match: same
 * columns, same row count, each value equal (integers exactly, other numbers
 * within the float tolerance), and rows in the order the query asked for, up
 * to ties on its sort keys.
 *
 * The ordering is the one recorded for the rows ({@link withOrdering}; every
 * run of a fixture records its query's). The top level is held to it only
 * when both sides are such answers: rows from raw SQL (a test's truth, a
 * stored table) come back in no order the query decides, so against them the
 * top level is compared as a set, and each nest is still held to its own
 * ordering. With no ordering on either side, the top level is a set and each
 * nest is compared in order.
 */
export function rowDifference(
   expected: Row[],
   actual: Row[],
   ordering?: RowOrdering,
): string | undefined {
   const columns = Object.keys(expected[0] ?? actual[0] ?? {}).sort();
   const actualColumns = Object.keys(actual[0] ?? expected[0] ?? {}).sort();
   if (JSON.stringify(columns) !== JSON.stringify(actualColumns)) {
      return `columns differ: ${columns.join(",")} against ${actualColumns.join(",")}`;
   }
   const recorded = orderings.get(expected) ?? orderings.get(actual);
   const known = ordering ?? recorded;
   const bothAnswers =
      ordering !== undefined ||
      (orderings.has(expected) && orderings.has(actual));
   const difference = rowsDifference(
      expected,
      actual,
      bothAnswers && known ? known : { orderBy: [], nests: known?.nests ?? {} },
      R4,
   );
   if (!difference?.values) return difference?.place;
   return `${difference.place}: ${difference.values}`;
}
