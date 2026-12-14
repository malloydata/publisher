// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The shared harness for each dialect's extract-describe conformance table.
 *
 * Every describer answers the same three questions, and each dialect's spec
 * states its answers as rows rather than longhand:
 *
 * - {@link typeTable}: a native type becomes the DuckDB type the copy stores,
 *   or is refused with a finding and the fix that clears it;
 * - {@link collationTable}: a collation becomes a comparison (byte-wise,
 *   order only, equality changed, unknown, unsupported);
 * - {@link describeSessionConformance}: on a fake driver, the statements a
 *   describe sends, and a driver error, a hang or a statement that is not one
 *   SELECT read as an unreachable origin.
 *
 * Each fails on empty input (no rows, no session cases) rather than passing
 * with nothing run. What only one dialect does stays a named `it` in that
 * dialect's spec.
 */

import type { Connection } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import {
   describeExtractColumns,
   type ExtractDescription,
} from "../../service/extracts/describe_extract";
import type { ExtractFinding } from "../../service/extracts/extract_findings";
import type { TextComparison } from "../../service/extracts/extract_types";

/**
 * A finding's fix, flattened: each edit of each alternative, in order, as
 * its expression (`set_query_column`) or `compare=<value>`
 * (`set_column_compare`). `[]` when the finding offers no fix.
 */
export function fixEdits(f: ExtractFinding): string[] {
   return f.fix.flatMap((x) =>
      x.edits.map((e) =>
         e.kind === "set_query_column" ? e.expression : `compare=${e.value}`,
      ),
   );
}

/** A comparison, spelled as a row reads it. */
export const bytewise: TextComparison = { kind: "bytewise" };
export const order = (collation: string): TextComparison => ({
   kind: "order",
   collation,
});
export const equality = (reason: string): TextComparison => ({
   kind: "equality",
   reason,
});
export const unknown = (reason: string): TextComparison => ({
   kind: "unknown",
   reason,
});

/** What a refused row's finding says. */
export interface Refusal {
   /** Default `extract-type-unmapped`. */
   readonly code?: string;
   /** The finding's column path, when a member is refused (`{}.bn`, `{}[]`). */
   readonly at?: string;
   /** {@link fixEdits} of the finding; `{}` stands for the column. */
   readonly fix?: readonly string[];
   /** The column a member's cast adds (`{}_bn`), when `at` names a member. */
   readonly adds?: string;
   /** The finding's message, exactly; `{}` stands for the column. */
   readonly message?: string;
   /** Text the message holds; `{}` stands for the column. */
   readonly says?: string;
   /** Text the finding's `why` holds, as written (no placeholder). */
   readonly why?: string;
   /** Text the first fix's note holds; `{}` stands for the column. */
   readonly note?: string;
   /** The first fix's `requiresConfirmation`. */
   readonly confirm?: boolean;
}

/** One row of a dialect's type table. */
export interface TypeRow<N = string> {
   /** The type as the dialect's describe reads it: its text, or a driver field. */
   readonly native: N;
   /** The test's name for a native that is not text. */
   readonly title?: string;
   /** The origin type the describe reports, when the row checks it. */
   readonly origin?: string;
   /** The DuckDB type the copy stores. Absent on a refused row. */
   readonly stored?: string;
   /** For text, how its one leaf compares (unacknowledged). */
   readonly text?: TextComparison;
   /** The finding that refuses it. */
   readonly refused?: Refusal;
}

/**
 * A row, or its short form: `[native, stored]`, or `[native, refusal]`
 * (see {@link refused}).
 */
export type TypeRowLike<N = string> =
   | TypeRow<N>
   | readonly [native: N, verdict: string | Refusal];

/** A type-unmapped refusal whose fix is `fix` (none: no fix offered). */
export const refused = (...fix: string[]): Refusal => ({ fix });

function rowOf<N>(row: TypeRowLike<N>): TypeRow<N> {
   if (!Array.isArray(row)) return row as TypeRow<N>;
   const [native, verdict] = row as readonly [N, string | Refusal];
   return typeof verdict === "string"
      ? { native, stored: verdict }
      : { native, refused: verdict };
}

/** Describes one column, named `column`, of native type `native`. */
export type DescribeOne<N> = (
   native: N,
   column: string,
) => Promise<ExtractDescription>;

const COLUMN = "c";

const fill = (s: string, column: string) => s.replaceAll("{}", column);

/** Asserts `d`, the description of one column of `row`'s type, against `row`. */
function expectTypeRow<N>(
   d: ExtractDescription,
   row: TypeRow<N>,
   column = COLUMN,
   options: { echoesOrigin?: boolean } = {},
): void {
   const label = row.title ?? String(row.native);
   expect(
      d.columns.map((c) => c.name),
      label,
   ).toEqual([column]);
   const [c] = d.columns;
   const origin =
      row.origin ?? (options.echoesOrigin ? String(row.native) : undefined);
   if (origin !== undefined) expect(c.originType, label).toBe(origin);
   if (row.text !== undefined) {
      expect(c.strings, label).toEqual([
         { path: column, comparison: row.text, acknowledged: false },
      ]);
   }
   const r = row.refused;
   if (r === undefined) {
      expect({ label, findings: d.findings, notices: d.notices }).toEqual({
         label,
         findings: [],
         notices: [],
      });
      expect(c.duckdbType, label).toBe(row.stored);
      return;
   }
   expect(c.duckdbType, label).toBeUndefined();
   expect(
      d.findings.map((f) => [f.code, f.severity, f.location.column]),
      label,
   ).toEqual([
      [r.code ?? "extract-type-unmapped", "error", fill(r.at ?? "{}", column)],
   ]);
   const [f] = d.findings;
   if (r.fix !== undefined) {
      expect(fixEdits(f), label).toEqual(r.fix.map((e) => fill(e, column)));
      // Each edit names the column (a member's cast adds its own), in the
      // target the describe was given.
      for (const edit of f.fix.flatMap((x) => x.edits)) {
         expect(edit.column, label).toBe(
            r.at === undefined ? column : fill(r.adds ?? r.at, column),
         );
         if ("queryName" in edit) expect(edit.queryName, label).toBe("q");
      }
   }
   if (r.message !== undefined) {
      expect(f.message, label).toBe(fill(r.message, column));
   }
   if (r.says !== undefined) {
      expect(f.message, label).toContain(fill(r.says, column));
   }
   if (r.why !== undefined) expect(f.why, label).toContain(r.why);
   if (r.note !== undefined) {
      expect(f.fix[0]?.note, label).toContain(fill(r.note, column));
   }
   if (r.confirm !== undefined) {
      expect(f.fix[0]?.requiresConfirmation, label).toBe(r.confirm);
   }
}

/**
 * One `it` per row: `describeOne` describes a column of the row's native
 * type, and the description must store it as the row says, or refuse it
 * with the row's finding and fix (and nothing else).
 */
export function typeTable<N = string>(
   title: string,
   rows: readonly TypeRowLike<N>[],
   describeOne: DescribeOne<N>,
   options: { echoesOrigin?: boolean } = {},
): void {
   describe(title, () => {
      it("has at least one row", () => {
         expect(rows.length).toBeGreaterThan(0);
      });
      for (const row of rows.map(rowOf)) {
         const label = row.title ?? String(row.native);
         const verdict = row.refused
            ? `refused (${row.refused.code ?? "extract-type-unmapped"})`
            : `stored as ${row.stored}`;
         it(`${label} is ${verdict}`, async () => {
            expectTypeRow(
               await describeOne(row.native, COLUMN),
               row,
               COLUMN,
               options,
            );
         });
      }
   });
}

/**
 * One `it` per row: `compare` reads the row's collation (by name, or none)
 * as the row's comparison, exactly.
 */
export function collationTable<N>(
   title: string,
   rows: readonly (readonly [N, TextComparison])[],
   compare: (collation: N) => TextComparison | Promise<TextComparison>,
   label: (collation: N) => string = (c) =>
      c === null || c === undefined ? "(none)" : String(c),
): void {
   describe(title, () => {
      it("has at least one row", () => {
         expect(rows.length).toBeGreaterThan(0);
      });
      for (const [collation, comparison] of rows) {
         it(`${label(collation)} compares ${comparison.kind}`, async () => {
            expect(await compare(collation)).toEqual(comparison);
         });
      }
   });
}

/** A fake origin: its connection, and what its driver was sent. */
export interface FakeOrigin {
   readonly connection: Connection;
   /** Each statement the driver was sent, in order. */
   sent(): readonly string[];
   /** Whether the describe cancelled its statement. */
   cancelled?(): boolean;
}

/** The session behaviour every connection-level describer shares. */
export interface SessionCases {
   /** `origin` describing `sql` sends exactly `statements`. */
   readonly sends?: {
      readonly origin: FakeOrigin;
      readonly sql: string;
      readonly statements: readonly string[];
   };
   /** A driver that fails: unreachable, with `message` (or text it holds). */
   readonly driverError?: {
      readonly origin: FakeOrigin;
      readonly sql: string;
      readonly message: string;
      readonly exact?: boolean;
   };
   /** Drivers that never answer: unreachable within the deadline, the statement cancelled where it can be. */
   readonly deadlines?: readonly {
      readonly title: string;
      readonly origin: () => FakeOrigin;
      readonly timeoutMs: number;
      readonly message: RegExp;
      readonly cancels?: boolean;
   }[];
   /** SQL that is not one SELECT: unreachable, "is not one SELECT". */
   readonly notOneSelect?: {
      readonly origin: (sql: string) => FakeOrigin;
      readonly sqls: readonly string[];
   };
}

/** Its findings' codes, and whether it described any column. */
const unreachable = (d: ExtractDescription) => [
   ...d.findings.map((f): string => f.code),
   ...(d.columns.length ? ["(columns)"] : []),
];

/** The shared session cases, each an `it`, for a describer on a fake driver. */
export function describeSessionConformance(
   dialect: string,
   cases: SessionCases,
): void {
   const target = { queryName: "q" } as const;
   describe(`the ${dialect} describe's session`, () => {
      const { sends, driverError, deadlines = [], notOneSelect } = cases;
      it("has at least one session case", () => {
         expect(
            [sends, driverError, ...deadlines, notOneSelect].filter(Boolean),
         ).not.toHaveLength(0);
      });
      if (sends) {
         it("sends the caller's SQL as exactly these statements", async () => {
            await describeExtractColumns(
               sends.origin.connection,
               { sql: sends.sql, columns: [] },
               { target },
            );
            expect(sends.origin.sent()).toEqual(sends.statements);
         });
      }
      if (driverError) {
         it("reads a driver error as an unreachable origin, never Malloy's types", async () => {
            const d = await describeExtractColumns(
               driverError.origin.connection,
               { sql: driverError.sql, columns: [] },
               { target },
            );
            expect(unreachable(d)).toEqual(["extract-origin-unreachable"]);
            if (driverError.exact) {
               expect(d.findings[0].message).toBe(driverError.message);
            } else {
               expect(d.findings[0].message).toContain(driverError.message);
            }
         });
      }
      for (const deadline of deadlines) {
         it(`gives up at the describe's deadline on ${deadline.title}, as an unreachable origin`, async () => {
            const origin = deadline.origin();
            const started = Date.now();
            const d = await describeExtractColumns(
               origin.connection,
               { sql: "SELECT 1", columns: [] },
               { target, timeoutMs: deadline.timeoutMs },
            );
            expect(Date.now() - started).toBeLessThan(5_000);
            expect(unreachable(d)).toEqual(["extract-origin-unreachable"]);
            expect(d.findings[0].message).toMatch(deadline.message);
            if (deadline.cancels !== undefined) {
               expect(origin.cancelled?.()).toBe(deadline.cancels);
            }
         });
      }
      if (notOneSelect) {
         it.each([...notOneSelect.sqls])(
            "refuses %p as not one SELECT",
            async (sql) => {
               const d = await describeExtractColumns(
                  notOneSelect.origin(sql).connection,
                  { sql, columns: [] },
                  { target },
               );
               expect(unreachable(d)).toEqual(["extract-origin-unreachable"]);
               expect(d.findings[0].message).toContain("is not one SELECT");
            },
         );
      }
   });
}
