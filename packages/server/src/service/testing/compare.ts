// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Comparing a query's rows with what a test expects (testing design, 3.3 and
 * open question 12):
 *
 *  - strings, integers, dates and timestamps compare exactly; a non-integer
 *    number compares within `tolerance.abs=` or `tolerance.rel=` (a value
 *    within either passes), and within a relative `1e-9` by default;
 *  - null equals null;
 *  - rows are a multiset unless the query writes an `order_by:`;
 *  - an expectation names the columns it checks: a result column it does not
 *    name is not compared.
 *
 * A difference is reported key-aligned, as table-diff tools do: rows matched
 * by the query's `group_by:` columns, each missing and each extra row shown,
 * and for a matched row only the cells that differ. A 5,000-row golden that
 * differs in one cell reports one cell.
 */

export type Cell = unknown;
export type Row = Record<string, Cell>;

export interface Tolerance {
   abs?: number;
   rel?: number;
}

export const DEFAULT_REL_TOLERANCE = 1e-9;

/** One line of a difference, for a person. */
export type DiffEntry =
   | { kind: "missing"; row: Row }
   | { kind: "extra"; row: Row }
   | {
        kind: "changed";
        key: Row;
        cells: { column: string; expected: Cell; actual: Cell }[];
     }
   | {
        kind: "moved";
        index: number;
        expected: Row;
        actual: Row;
        /** The columns that differ, as the verdict judged them. */
        cells: string[];
     }
   | { kind: "column"; column: string };

export interface Comparison {
   equal: boolean;
   /** How many rows differ: the test's failure count. */
   failures: number;
   diff: DiffEntry[];
}

/** A cell read as a time, when both sides are one: an ISO string or a Date. */
function asTime(v: Cell): number | undefined {
   if (v instanceof Date) return v.getTime();
   if (typeof v !== "string") return undefined;
   if (
      !/^\d{4}-\d{2}-\d{2}([ T]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})?)?$/.test(
         v,
      )
   ) {
      return undefined;
   }
   const iso = v.length === 10 ? `${v}T00:00:00Z` : v.replace(" ", "T");
   const withZone = /Z|[+-]\d{2}:?\d{2}$/.test(iso) ? iso : `${iso}Z`;
   const t = Date.parse(withZone);
   return Number.isNaN(t) ? undefined : t;
}

/** A cell as an exact integer, when it is one: a bigint, a safe integer, or integer text. */
function asBigInt(v: Cell): bigint | undefined {
   if (typeof v === "bigint") return v;
   if (typeof v === "number") {
      return Number.isSafeInteger(v) ? BigInt(v) : undefined;
   }
   if (typeof v === "string" && /^\s*-?\d+\s*$/.test(v)) {
      return BigInt(v.trim());
   }
   return undefined;
}

/** A nested cell (a nested view's rows, a record) as JSON a golden can hold. */
function nestedText(v: Cell): string | undefined {
   if (v === null || typeof v !== "object" || v instanceof Date) {
      return undefined;
   }
   return JSON.stringify(v, (_k, x: unknown) =>
      typeof x === "bigint" ? x.toString() : x,
   );
}

function asNumber(v: Cell): number | undefined {
   if (typeof v === "number") return v;
   if (typeof v === "bigint") return Number(v);
   if (typeof v === "string" && v.trim() !== "" && !Number.isNaN(Number(v))) {
      return Number(v);
   }
   return undefined;
}

function isNullish(v: Cell): boolean {
   return v === null || v === undefined || v === "";
}

/**
 * Whether an actual cell matches an expected one. `loose` reads an expected
 * string as the number, time or boolean it spells (a CSV golden's cells are
 * all text, and its null is parsed as null: see {@link parseCsv}).
 * `temporal` says whether the column is typed as a date or timestamp: text
 * compares as an instant only in one (or against a Date), so a text column
 * holding `2026-03-01` does not match `2026-03-01 00:00:00`. Undefined when
 * the column's type is unknown, and then the text's shape decides.
 */
export function cellsEqual(
   expected: Cell,
   actual: Cell,
   tolerance: Tolerance = {},
   loose = false,
   temporal?: boolean,
): boolean {
   if (expected === null || expected === undefined) {
      return actual === null || actual === undefined;
   }
   const nestedActual = nestedText(actual);
   if (nestedActual !== undefined || nestedText(expected) !== undefined) {
      // Compared whole, as the JSON a golden file holds it in.
      const e =
         typeof expected === "string" && loose
            ? expected
            : nestedText(expected);
      return e !== undefined && e === nestedActual;
   }
   if (actual === null || actual === undefined) return false;
   const e =
      typeof expected === "number" || loose ? asNumber(expected) : undefined;
   const a = asNumber(actual);
   if (
      e !== undefined &&
      a !== undefined &&
      (typeof expected === "number" || typeof actual !== "string")
   ) {
      if (tolerance.abs === undefined && tolerance.rel === undefined) {
         // Integers compare exactly, past 2^53 too: a bigint and the text
         // a golden holds are not rounded through a number.
         const eb = asBigInt(expected);
         const ab = asBigInt(actual);
         if (eb !== undefined && ab !== undefined) return eb === ab;
         if (Number.isInteger(e) && Number.isInteger(a)) return e === a;
      }
      // An infinity equals only itself; a tolerance is for finite numbers.
      if (!Number.isFinite(e) || !Number.isFinite(a)) return e === a;
      const diff = Math.abs(e - a);
      if (diff === 0) return true;
      const abs = tolerance.abs;
      const rel =
         tolerance.rel ??
         (abs === undefined ? DEFAULT_REL_TOLERANCE : undefined);
      if (abs !== undefined && diff <= abs) return true;
      if (
         rel !== undefined &&
         diff <= rel * Math.max(Math.abs(e), Math.abs(a))
      ) {
         return true;
      }
      return false;
   }
   if (
      temporal !== false ||
      expected instanceof Date ||
      actual instanceof Date
   ) {
      const et = asTime(expected);
      const at = asTime(actual);
      if (et !== undefined && at !== undefined) return et === at;
   }
   if (typeof actual === "boolean") {
      if (typeof expected === "boolean") return expected === actual;
      if (loose && typeof expected === "string") {
         return expected.toLowerCase() === String(actual);
      }
      return false;
   }
   return String(expected) === String(actual);
}

/** The columns an expectation names, in the order first written. */
export function expectedColumns(rows: readonly Row[]): string[] {
   const out: string[] = [];
   for (const row of rows) {
      for (const k of Object.keys(row)) if (!out.includes(k)) out.push(k);
   }
   return out;
}

function project(row: Row, columns: readonly string[]): Row {
   const out: Row = {};
   for (const c of columns) out[c] = row[c];
   return out;
}

function rowsEqual(
   expected: Row,
   actual: Row,
   columns: readonly string[],
   cellEqual: (column: string, e: Cell, a: Cell) => boolean,
): boolean {
   return columns.every((c) => cellEqual(c, expected[c], actual[c]));
}

/**
 * Compare `actual` with `expected`. `keys` are the query's grouping columns,
 * used to align rows when every one is among the expected columns;
 * `ordered` when the query writes an `order_by:`.
 */
export function compareRows(
   expected: readonly Row[],
   actual: readonly Row[],
   options: {
      keys?: readonly string[];
      ordered?: boolean;
      tolerance?: Tolerance;
      /** Expected cells are text (a CSV golden). */
      loose?: boolean;
      /** Compare these columns; default, the ones the expectation names. */
      columns?: readonly string[];
      /**
       * The result's columns typed as a date or timestamp; absent when the
       * types are unknown (see {@link cellsEqual}).
       */
      temporal?: readonly string[];
   } = {},
): Comparison {
   const tolerance = options.tolerance ?? {};
   const loose = options.loose ?? false;
   const columns = options.columns ?? expectedColumns(expected);
   const temporal = options.temporal;
   const cellEqual = (c: string, e: Cell, a: Cell) =>
      cellsEqual(e, a, tolerance, loose, temporal && temporal.includes(c));
   const diff: DiffEntry[] = [];
   const actualColumns = new Set(actual.flatMap((r) => Object.keys(r)));
   if (actual.length > 0) {
      for (const c of columns) {
         if (!actualColumns.has(c)) diff.push({ kind: "column", column: c });
      }
   }
   if (diff.length > 0) {
      return { equal: false, failures: Math.max(expected.length, 1), diff };
   }

   if (options.ordered) {
      const n = Math.max(expected.length, actual.length);
      let failures = 0;
      for (let i = 0; i < n; i++) {
         const e = expected[i];
         const a = actual[i];
         if (e === undefined) {
            diff.push({ kind: "extra", row: project(a!, columns) });
            failures++;
         } else if (a === undefined) {
            diff.push({ kind: "missing", row: e });
            failures++;
         } else if (!rowsEqual(e, a, columns, cellEqual)) {
            diff.push({
               kind: "moved",
               index: i,
               expected: e,
               actual: project(a, columns),
               cells: columns.filter((c) => !cellEqual(c, e[c], a[c])),
            });
            failures++;
         }
      }
      return { equal: failures === 0, failures, diff };
   }

   const keys = (options.keys ?? []).filter((k) => columns.includes(k));
   // A fractional key compares within a tolerance, which an exact lookup
   // cannot do: such rows pair as a multiset instead.
   const fractional = (rows: readonly Row[]) =>
      rows.some((r) =>
         keys.some((k) => {
            const n = typeof r[k] === "string" ? undefined : asNumber(r[k]);
            return n !== undefined && !Number.isInteger(n);
         }),
      );
   const keyed =
      keys.length > 0 &&
      keys.length < columns.length &&
      keysAreUnique(expected, keys) &&
      !fractional(expected) &&
      !fractional(actual);
   if (keyed) {
      const keyOf = (row: Row) =>
         JSON.stringify(keys.map((k) => normalizeKey(row[k])));
      const actualByKey = new Map<string, Row[]>();
      for (const a of actual) {
         const k = keyOf(a);
         actualByKey.set(k, [...(actualByKey.get(k) ?? []), a]);
      }
      let failures = 0;
      for (const e of expected) {
         const k = keyOf(e);
         const matches = actualByKey.get(k);
         // "01" and "1" share a bucket: a row whose key cells match by the
         // scalar rules is taken first, so the verdict never depends on
         // the order the rows came back in.
         const exact =
            matches?.findIndex((a) =>
               keys.every((key) => cellEqual(key, e[key], a[key])),
            ) ?? -1;
         const a = exact > 0 ? matches!.splice(exact, 1)[0] : matches?.shift();
         if (!a) {
            diff.push({ kind: "missing", row: e });
            failures++;
            continue;
         }
         // The key found the candidate; its cells still compare by the
         // scalar rules, so "01" and "1" align but do not match.
         const cells = columns
            .filter((c) => !cellEqual(c, e[c], a[c]))
            .map((c) => ({ column: c, expected: e[c], actual: a[c] }));
         if (cells.length > 0) {
            diff.push({ kind: "changed", key: project(e, keys), cells });
            failures++;
         }
      }
      for (const rest of actualByKey.values()) {
         for (const a of rest) {
            diff.push({ kind: "extra", row: project(a, columns) });
            failures++;
         }
      }
      return { equal: failures === 0, failures, diff };
   }

   // A multiset of whole rows.
   const equal = (e: Row, a: Row) => rowsEqual(e, a, columns, cellEqual);
   // Every comparison may use a tolerance (non-integers have a default),
   // so pairs are always re-tried.
   const partner = multisetMatch(expected, actual, equal, true);
   const unmatched = actual.filter((_, j) => !partner.includes(j));
   let failures = 0;
   expected.forEach((e, i) => {
      if (partner[i] < 0) {
         diff.push({ kind: "missing", row: e });
         failures++;
      }
   });
   // One row expected and one returned, unequal: say which cells differ.
   const missing = diff.filter((d) => d.kind === "missing");
   if (
      missing.length === 1 &&
      unmatched.length === 1 &&
      expected.length === 1
   ) {
      const e = (missing[0] as { row: Row }).row;
      const a = unmatched[0];
      return {
         equal: false,
         failures: 1,
         diff: [
            {
               kind: "changed",
               key: {},
               cells: columns
                  .filter((c) => !cellEqual(c, e[c], a[c]))
                  .map((c) => ({ column: c, expected: e[c], actual: a[c] })),
            },
         ],
      };
   }
   for (const a of unmatched) {
      diff.push({ kind: "extra", row: project(a, columns) });
      failures++;
   }
   return { equal: failures === 0, failures, diff };
}

/**
 * Pair each expected row with an equal actual row, each actual row used once:
 * the index of each expected row's partner, or -1. Exact equality is an
 * equivalence, so first-fit pairs as many rows as any pairing can. Within a
 * tolerance it is not (0 and 1 both match 0.5 at abs 0.6), so `tolerant`
 * also tries to re-pair an earlier match (augmenting paths), and a result's
 * row order cannot change the verdict.
 */
function multisetMatch(
   expected: readonly Row[],
   actual: readonly Row[],
   equal: (e: Row, a: Row) => boolean,
   tolerant: boolean,
): number[] {
   const partner = expected.map(() => -1);
   const owner = actual.map(() => -1);
   expected.forEach((e, i) => {
      const j = actual.findIndex((a, k) => owner[k] < 0 && equal(e, a));
      if (j >= 0) {
         partner[i] = j;
         owner[j] = i;
      }
   });
   if (!tolerant) return partner;
   const augment = (i: number, seen: Set<number>): boolean => {
      for (let j = 0; j < actual.length; j++) {
         if (seen.has(j) || !equal(expected[i], actual[j])) continue;
         seen.add(j);
         if (owner[j] < 0 || augment(owner[j], seen)) {
            partner[i] = j;
            owner[j] = i;
            return true;
         }
      }
      return false;
   };
   for (let i = 0; i < expected.length; i++) {
      if (partner[i] < 0) augment(i, new Set());
   }
   return partner;
}

function normalizeKey(v: Cell): unknown {
   if (isNullish(v)) return null;
   const t = asTime(v);
   if (t !== undefined) return `t${t}`;
   const n = asNumber(v);
   if (n !== undefined) return n;
   return String(v);
}

function keysAreUnique(rows: readonly Row[], keys: readonly string[]): boolean {
   const seen = new Set<string>();
   for (const r of rows) {
      const k = JSON.stringify(keys.map((c) => normalizeKey(r[c])));
      if (seen.has(k)) return false;
      seen.add(k);
   }
   return true;
}

/** A cell as a person reads it in a diff. */
export function showCell(v: Cell): string {
   if (v === null || v === undefined) return "null";
   if (v instanceof Date) return v.toISOString();
   if (typeof v === "string") return JSON.stringify(v);
   return String(v);
}

/** `region="emea" revenue=42.5` */
export function showRow(row: Row): string {
   return Object.entries(row)
      .map(([k, v]) => `${k}=${showCell(v)}`)
      .join(" ");
}

// ── CSV, for golden files ───────────────────────────────────────────────

/**
 * Parse a CSV with a header row into rows of text (RFC 4180 quoting). An
 * unquoted empty cell is null and a quoted one (`""`) the empty string, as
 * {@link toCsv} writes them. A blank line is skipped, except under a
 * one-column header, where it is the row whose one cell is null. Throws on
 * a quoted cell left open at the end of the text.
 */
export function parseCsv(text: string): {
   columns: string[];
   rows: Row[];
} {
   const records: (string | null)[][] = [];
   let field = "";
   let record: (string | null)[] = [];
   let quoted = false;
   let wasQuoted = false;
   let i = 0;
   const cell = () => (field === "" && !wasQuoted ? null : field);
   const src = text.replace(/^\uFEFF/, "");
   while (i < src.length) {
      const ch = src[i];
      if (quoted) {
         if (ch === '"') {
            if (src[i + 1] === '"') {
               field += '"';
               i += 2;
               continue;
            }
            quoted = false;
            i++;
            continue;
         }
         field += ch;
         i++;
         continue;
      }
      if (ch === '"' && field === "") {
         quoted = true;
         wasQuoted = true;
         i++;
      } else if (ch === ",") {
         record.push(cell());
         field = "";
         wasQuoted = false;
         i++;
      } else if (ch === "\n" || ch === "\r") {
         record.push(cell());
         records.push(record);
         record = [];
         field = "";
         wasQuoted = false;
         i += ch === "\r" && src[i + 1] === "\n" ? 2 : 1;
      } else {
         field += ch;
         i++;
      }
   }
   // A quote still open at the end is a damaged file, never a value.
   if (quoted)
      throw new Error("a quoted cell is not closed before the file ends");
   if (field !== "" || wasQuoted || record.length > 0) {
      record.push(cell());
      records.push(record);
   }
   const blank = (r: (string | null)[]) => r.length === 1 && r[0] === null;
   const firstLine = records.findIndex((r) => !blank(r));
   if (firstLine < 0) return { columns: [], rows: [] };
   const header = records[firstLine].map((h) => h ?? "");
   const body = records
      .slice(firstLine + 1)
      .filter((r) => header.length === 1 || !blank(r));
   return {
      columns: header,
      rows: body.map((r) =>
         Object.fromEntries(header.map((h, j) => [h, r[j] ?? null])),
      ),
   };
}

/** A cell as CSV: null as nothing, the empty string as `""`, a nested cell as JSON. */
function csvCell(v: Cell): string {
   if (v === null || v === undefined) return "";
   const s = v instanceof Date ? v.toISOString() : (nestedText(v) ?? String(v));
   return s === "" || /[",\r\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
}

/** Rows as CSV, with a header of `columns`. */
export function toCsv(
   columns: readonly string[],
   rows: readonly Row[],
): string {
   return [
      columns.map(csvCell).join(","),
      ...rows.map((r) => columns.map((c) => csvCell(r[c])).join(",")),
   ]
      .map((line) => `${line}\n`)
      .join("");
}
