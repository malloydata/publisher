// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The shared harness for each dialect's exact-read conformance: the SQL a
 * read wraps an extract's SQL in, the check columns it adds (each with its
 * witness), and what a row of those checks' first values fails the build
 * with. Each dialect's spec states its answers as data; what only one
 * dialect does stays a named `it` there.
 */

import { describe, expect, it } from "bun:test";
import type { ExtractDescribedColumn } from "../../service/extracts/extract_types";
import type { PlannedExtract } from "../../service/materialization/domain/extract_generation";
import {
   type ExtractOriginRead,
   originReadFor,
} from "../../service/materialization/run/extract_origin_read";

/** One finding a flagged row raises, as a row states it. */
export interface LostRow {
   readonly column: string;
   readonly message: string;
   readonly why: string;
   /** The cast the finding offers, and its note; absent, no fix. */
   readonly cast?: { readonly expression: string; readonly note: string };
}

/** A read's conformance, as data. */
export interface OriginReadCases {
   readonly planned: PlannedExtract;
   readonly described: readonly ExtractDescribedColumn[];
   /** The dialect's read, given the plan and its described columns. */
   readonly read: (
      planned: PlannedExtract,
      described?: readonly ExtractDescribedColumn[],
   ) => ExtractOriginRead;
   /** `wrap(planned.sql)` exactly. */
   readonly wrap?: string;
   readonly checks: readonly string[];
   /** Each check's witness, when the read names flagged values. */
   readonly witnesses?: Readonly<Record<string, string>>;
   /** Check rows that raise nothing. */
   readonly clean?: readonly Record<string, unknown>[];
   /** A flagged check row, and every `extract-precision-lost` it raises. */
   readonly flagged?: readonly {
      readonly row: Record<string, unknown>;
      readonly findings: readonly LostRow[];
   }[];
   /** The read is refused without the columns described at build. */
   readonly describedAtBuild?: boolean;
   /** Whether a finding's location names its column (SQL Server's does not). */
   readonly locatesColumn?: boolean;
}

/** `row` as the full finding the read raises for `planned`. */
export function lost(
   planned: PlannedExtract,
   row: LostRow,
   locatesColumn = true,
): ReturnType<ExtractOriginRead["findings"]>[number] {
   return {
      code: "extract-precision-lost",
      severity: "error",
      location: {
         file: planned.modelPath,
         line: planned.line,
         queryName: planned.queryName,
         ...(locatesColumn ? { column: row.column } : {}),
      },
      message: row.message,
      why: row.why,
      fix: row.cast
         ? [
              {
                 requiresConfirmation: true,
                 note: row.cast.note,
                 edits: [
                    {
                       kind: "set_query_column",
                       queryName: planned.queryName,
                       column: row.column,
                       expression: row.cast.expression,
                    },
                 ],
              },
           ]
         : [],
   };
}

/** The shared exact-read cases, each an `it`, for origin type `dialect`. */
export function originReadConformance(
   dialect: string,
   cases: OriginReadCases,
): void {
   const { planned, described } = cases;
   const read = () => cases.read(planned, described);
   describe(`the ${dialect} exact read's conformance`, () => {
      it("has at least one check, and at least one check row", () => {
         expect(cases.checks.length).toBeGreaterThan(0);
         expect(
            (cases.clean?.length ?? 0) + (cases.flagged?.length ?? 0),
         ).toBeGreaterThan(0);
      });

      it("is the read production builds use for the origin type", () => {
         const production = originReadFor(
            dialect,
            planned,
            undefined,
            described,
         );
         expect(production.wrap(planned.sql)).toBe(read().wrap(planned.sql));
         expect(production.checks).toEqual(read().checks);
      });

      if (cases.describedAtBuild) {
         it("is refused without its columns described at build", () => {
            expect(() => originReadFor(dialect, planned)).toThrow(
               `its origin ${planned.originConnection} is described at build, which this run cannot`,
            );
         });
      }

      const { wrap } = cases;
      if (wrap !== undefined) {
         it("wraps the extract's SQL as exactly this", () => {
            expect(read().wrap(planned.sql)).toBe(wrap);
         });
      }

      it("adds its checks, each with its witness, every one in the SQL", () => {
         const r = read();
         expect(r.checks).toEqual(cases.checks);
         if (cases.witnesses !== undefined) {
            expect(r.witnesses).toEqual(cases.witnesses);
         }
         const sql = r.wrap(planned.sql);
         for (const c of [...r.checks, ...Object.values(r.witnesses ?? {})]) {
            expect(sql).toContain(`${c}`);
         }
      });

      for (const row of cases.clean ?? []) {
         const shown = JSON.stringify(row, (_k, v: unknown) =>
            typeof v === "bigint" ? `${v}n` : v,
         );
         it(`raises nothing on ${shown}`, () => {
            expect(read().findings(row)).toEqual([]);
         });
      }

      for (const { row, findings } of cases.flagged ?? []) {
         it(`fails ${findings.map((f) => f.column).join(", ")} with extract-precision-lost, naming the value`, () => {
            expect(read().findings(row)).toEqual(
               findings.map((f) => lost(planned, f, cases.locatesColumn)),
            );
         });
      }
   });
}
