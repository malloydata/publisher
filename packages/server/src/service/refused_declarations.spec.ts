// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A refused source's stored-table declarations stay listed in the served
 * plan (refused_declarations.ts): every route form the registry reads, the
 * rollups in its body, and, for a file the lexer cannot read, every source a
 * stored-table note tags. Listed and refused, never absent.
 */
import { describe, expect, it } from "bun:test";
import type { LoadFinding } from "./load_findings";
import { refusedStoredDeclarations } from "./refused_declarations";

const ROOT = "/pkg";

function refused(name: string, code = "load-table-missing"): LoadFinding {
   return {
      id: "x",
      scope: "source",
      cause: "origin",
      code,
      severity: "error",
      message: "m",
      why: "w",
      phase: "load",
      detectedAt: "2026-01-01T00:00:00.000Z",
      location: { file: "m.malloy", sourceName: name },
   };
}

function wholeFile(code = "load-compile-failed"): LoadFinding {
   return {
      ...refused("x", code),
      scope: "model",
      location: { file: "m.malloy" },
   };
}

function listed(text: string, findings: LoadFinding[]) {
   return Object.values(
      refusedStoredDeclarations(ROOT, "m.malloy", text, findings),
   ).map((r) => [r.origin, r.name, r.reason]);
}

describe("refusedStoredDeclarations", () => {
   it("reads a block note as the compiler does", () => {
      const text = [
         '#|(materialize) name="gone_t"',
         "|#",
         "source: gone is duckdb.table('data/gone.csv') extend {}",
         "",
      ].join("\n");
      expect(listed(text, [refused("gone")])).toEqual([
         ["materialize", "gone", "load-table-missing"],
      ]);
   });

   it("reads a note on the definition itself, after the keyword", () => {
      const text = [
         "source:",
         '  #(materialize) name="gone_t"',
         "  gone is duckdb.table('data/gone.csv') extend {}",
         "",
      ].join("\n");
      expect(listed(text, [refused("gone")])).toEqual([
         ["materialize", "gone", "load-table-missing"],
      ]);
   });

   it("lists a #@ persist source, its persisted views and a persisted query", () => {
      const text = [
         "#@ persist",
         "source: gone is duckdb.table('data/gone.csv') extend {",
         "  #@ persist",
         "  view: by_a is { group_by: a }",
         "}",
         "#@ persist",
         "query: q is gone -> { group_by: a }",
         "",
      ].join("\n");
      expect(
         listed(text, [
            refused("gone"),
            {
               ...refused("q", "load-dependency-refused"),
               location: { file: "m.malloy", queryName: "q" },
            },
         ]),
      ).toEqual([
         ["persist", "gone", "load-table-missing"],
         ["view", "gone__by_a__view", "load-table-missing"],
         ["query", "q__query", "load-dependency-refused"],
      ]);
   });

   it("lists a #(rollup) on a refused source's measure, keyed as the plan keys it", () => {
      const text = [
         "source: gone is duckdb.table('data/gone.csv') extend {",
         '  #(rollup) grain=["a"]',
         "  measure: total is count()",
         "}",
         "",
      ].join("\n");
      const entries = Object.values(
         refusedStoredDeclarations(ROOT, "m.malloy", text, [refused("gone")]),
      );
      expect(entries.map((r) => [r.origin, r.reason])).toEqual([
         ["rollup", "load-table-missing"],
      ]);
      expect(entries[0].name).toStartWith("gone__rollup__a__");
      expect(entries[0].sourceID).toEndWith(
         "/pkg/m.malloy.preaggregate.malloy",
      );
   });

   it("lists nothing a refused part does not declare", () => {
      const text = [
         '#(materialize) name="kept_t"',
         "source: kept is duckdb.table('data/t.csv') extend {}",
         "source: gone is duckdb.table('data/gone.csv')",
         "",
      ].join("\n");
      expect(listed(text, [refused("gone")])).toEqual([]);
   });

   it("lists every stored-table source of a file the lexer cannot read, refused", () => {
      const text = [
         '#(materialize) name="gone_t"',
         "source: gone is duckdb.table('data/gone.csv') extend {",
         "  dimension: d is (a",
         "}",
         "",
      ].join("\n");
      expect(listed(text, [wholeFile()])).toEqual([
         ["materialize", "gone", "load-compile-failed"],
      ]);
   });
});
