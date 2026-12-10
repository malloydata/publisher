// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test coverage (T4): which of a package's published sources and named
 * queries no test is written on. A source counts as covered by a test on
 * itself, one of its fields, or a named query over it; a named query by a
 * test on it. It says where a test is missing, not how good one is: that is
 * mutation testing's question (mutation.ts).
 */

import type { TestDeclaration } from "./test_note";

/** What coverage reads of one discovered model. */
export interface CoverageModel {
   inTestFile: boolean;
   tests: TestDeclaration[];
   querySource: (queryName: string) => string | undefined;
   exported: { sources: string[]; queries: string[] };
}

export interface PackageCoverage {
   environment: string;
   package: string;
   sources: { covered: number; total: number; untested: string[] };
   queries: { covered: number; total: number; untested: string[] };
}

export function coverageOf(
   environment: string,
   pkg: string,
   models: readonly CoverageModel[],
): PackageCoverage {
   const sources = new Set<string>();
   const queries = new Set<string>();
   for (const m of models) {
      if (m.inTestFile) continue;
      for (const s of m.exported.sources) sources.add(s);
      for (const q of m.exported.queries) queries.add(q);
   }
   const coveredSources = new Set<string>();
   const coveredQueries = new Set<string>();
   for (const m of models) {
      for (const t of m.tests) {
         if (t.tags.includes("generated")) continue;
         if (t.placement === "query") {
            coveredQueries.add(t.subject);
            const over = m.querySource(t.subject);
            if (over) coveredSources.add(over);
         } else {
            coveredSources.add(t.subject.split(".")[0]);
         }
      }
   }
   const part = (all: Set<string>, covered: Set<string>) => {
      const untested = [...all].filter((n) => !covered.has(n)).sort();
      return {
         covered: all.size - untested.length,
         total: all.size,
         untested,
      };
   };
   return {
      environment,
      package: pkg,
      sources: part(sources, coveredSources),
      queries: part(queries, coveredQueries),
   };
}

/** The coverage lines for stderr. */
export function coverageLines(coverage: readonly PackageCoverage[]): string[] {
   const lines: string[] = [];
   for (const c of coverage) {
      if (c.sources.total + c.queries.total === 0) continue;
      const untested = [...c.sources.untested, ...c.queries.untested];
      lines.push(
         `  coverage  ${c.environment}/${c.package}: sources ${c.sources.covered}/${c.sources.total}, named queries ${c.queries.covered}/${c.queries.total}` +
            (untested.length > 0
               ? `; no test on ${untested.slice(0, 8).join(", ")}${untested.length > 8 ? ` and ${untested.length - 8} more` : ""}`
               : ""),
      );
   }
   return lines;
}
