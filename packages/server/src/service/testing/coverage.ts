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
   /** The model's package-relative path: a source's identity is its file and name. */
   path: string;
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

/** The model whose file `url` names, by the longest package path it ends with. */
function modelOfUrl(
   models: readonly CoverageModel[],
   url: string | undefined,
): string | undefined {
   if (url === undefined) return undefined;
   let file = url;
   try {
      file = decodeURIComponent(new URL(url).pathname);
   } catch {
      // Not a URL: match the text as written.
   }
   let best: string | undefined;
   for (const m of models) {
      if (
         (file === m.path || file.endsWith(`/${m.path}`)) &&
         m.path.length > (best?.length ?? -1)
      ) {
         best = m.path;
      }
   }
   return best;
}

/**
 * Coverage of one package. A source or named query is its model file and
 * name, so two files that each define `orders` are two sources. A test
 * covers the definition in the file its note is written in; a name that
 * file does not export (a test file's query over an imported source) covers
 * every exported definition of that name, since the import is not known here.
 */
export function coverageOf(
   environment: string,
   pkg: string,
   models: readonly CoverageModel[],
): PackageCoverage {
   const key = (file: string, name: string) => JSON.stringify([file, name]);
   const sources = new Map<string, { file: string; name: string }>();
   const queries = new Map<string, { file: string; name: string }>();
   for (const m of models) {
      if (m.inTestFile) continue;
      for (const s of m.exported.sources) {
         sources.set(key(m.path, s), { file: m.path, name: s });
      }
      for (const q of m.exported.queries) {
         queries.set(key(m.path, q), { file: m.path, name: q });
      }
   }
   const cover = (
      all: Map<string, { file: string; name: string }>,
      covered: Set<string>,
      file: string,
      name: string,
   ) => {
      const own = key(file, name);
      if (all.has(own)) {
         covered.add(own);
         return;
      }
      for (const [k, d] of all) if (d.name === name) covered.add(k);
   };
   const coveredSources = new Set<string>();
   const coveredQueries = new Set<string>();
   for (const m of models) {
      for (const t of m.tests) {
         if (t.check.kind === "field" && t.check.check.kind === "join_fanout")
            continue;
         const file = modelOfUrl(models, t.at?.url) ?? m.path;
         if (t.placement === "query") {
            cover(queries, coveredQueries, file, t.subject);
            const over = m.querySource(t.subject);
            if (over) cover(sources, coveredSources, file, over);
         } else {
            cover(sources, coveredSources, file, t.subject.split(".")[0]);
         }
      }
   }
   const part = (
      all: Map<string, { file: string; name: string }>,
      covered: Set<string>,
   ) => {
      const names = new Map<string, number>();
      for (const d of all.values()) {
         names.set(d.name, (names.get(d.name) ?? 0) + 1);
      }
      const untested = [...all]
         .filter(([k]) => !covered.has(k))
         .map(([, d]) =>
            (names.get(d.name) ?? 0) > 1 ? `${d.name} (${d.file})` : d.name,
         )
         .sort();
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
