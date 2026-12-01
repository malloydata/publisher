// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A BigQuery table path, placed: its projects, its dataset and its name, as
 * Malloy writes it, a domain-scoped project ID (`example.com:proj`) included;
 * the projects SQL text names; and what a dry run says a query reads.
 */

import { describe, expect, it } from "bun:test";
import {
   bqPathSegments,
   type DryRunFallback,
   dryRunReads,
   MAX_REFERENCED_TABLES,
   placeTable,
   sqlProjects,
   sqlWithoutLiterals,
} from "./bigquery";
import type { DryRunStatistics } from "./catalog_io";

describe("a BigQuery table path, placed", () => {
   it("places a domain-scoped project ID as one project", () => {
      expect(placeTable("`example.com:proj`.ds.t", ["x"])).toEqual({
         projects: ["example.com:proj"],
         dataset: "example.com:proj.ds",
         datasetName: "ds",
         name: "t",
      });
      expect(bqPathSegments("example.com:proj.ds")).toEqual([
         "example.com:proj",
         "ds",
      ]);
   });

   it("places the paths it placed before", () => {
      expect(placeTable("`p-1`.ds.t", ["x"])?.projects).toEqual(["p-1"]);
      expect(placeTable("`p-1.ds.t`", ["x"])?.dataset).toBe("p-1.ds");
      expect(placeTable("ds.t", ["x", "y"])).toEqual({
         projects: ["x", "y"],
         dataset: "ds",
         datasetName: "ds",
         name: "t",
      });
   });

   it("places no path it cannot read", () => {
      expect(placeTable("t", ["x"])).toBeUndefined();
      expect(placeTable("a.b.c.d", ["x"])).toBeUndefined();
      expect(placeTable("ds.events_*", ["x"])).toBeUndefined();
      // A colon is a project's alone, and a project is only first of three.
      expect(placeTable("example.com:proj.t", ["x"])).toBeUndefined();
      expect(placeTable("p.ds.t:x", ["x"])).toBeUndefined();
   });

   it("names a domain-scoped project SQL reads", () => {
      expect(sqlProjects("SELECT * FROM `example.com:my-proj`.ds.t")).toEqual([
         "example.com:my-proj",
      ]);
   });
});

/**
 * The projects SQL text names, outside its literals and comments: a dotted
 * literal (a domain in a filter) or a commented-out table names none, a
 * table path does, and text that cannot be lexed whole is read whole.
 */
describe("the projects SQL text names", () => {
   it("blanks each kind of literal and comment, and keeps a backquoted identifier", () => {
      const cases: [string, string][] = [
         ["a 'x.y.z' b", "a   b"],
         ['a "x.y.z" b', "a   b"],
         ["a '''x\n'y'.z''' b", "a   b"],
         ['a """x\n"y".z""" b', "a   b"],
         ["a r'x\\'y' b", "a   b"],
         ['a R"x" b', "a   b"],
         ["a b'x' c", "a   c"],
         ["a rb'x' c", "a   c"],
         ["a BR'''x''' c", "a   c"],
         ["a 'it\\'s' b", "a   b"],
         ["a 'x\\\\' b", "a   b"],
         ["a -- x.y.z\nb", "a  \nb"],
         ["a # x.y.z\nb", "a  \nb"],
         ["a /* x.y.z\n*/ b", "a   b"],
         ["a -- trailing", "a  "],
         ["`p-1`.ds.t", "`p-1`.ds.t"],
         ["`it's`.ds.t", "`it's`.ds.t"],
         ["`a--b`.ds.t", "`a--b`.ds.t"],
         ["`a\\`b`.ds.t", "`a\\`b`.ds.t"],
         ["'a' 'b'", "   "],
         ["chr'x'", "chr "],
      ];
      for (const [sql, out] of cases) {
         expect(sqlWithoutLiterals(sql)).toBe(out);
      }
   });

   it("answers undefined for a literal, a block comment or an identifier left open, or a one-line literal past its line", () => {
      for (const sql of [
         "a 'x",
         'a "x',
         "a '''x''",
         'a """x',
         "a 'x\\'",
         "a /* x",
         "a `p.ds",
         "a 'x\ny'",
         "a 'x\ry'",
      ]) {
         expect(sqlWithoutLiterals(sql)).toBeUndefined();
      }
   });

   it("names no project a literal or a comment names, and every one a table path does", () => {
      expect(
         sqlProjects(
            [
               "SELECT * FROM `real-proj.ds.t` -- other-proj.ds.t",
               "WHERE host != 'privaterelay.appleid.com' /* third-proj.ds.t */",
               'AND x != r"fourth-proj.ds.t" # fifth-proj.ds.t',
               "UNION ALL SELECT * FROM second-proj.ds.u",
            ].join("\n"),
         ).sort(),
      ).toEqual(["real-proj", "second-proj"]);
   });

   it("reads text it cannot lex whole as it is, over-reading", () => {
      expect(
         sqlProjects("SELECT 'unclosed FROM privaterelay.appleid.com").sort(),
      ).toEqual(["privaterelay"]);
   });

   it("still reads a struct path whose alias looks like a project: only a dry run tells them apart", () => {
      expect(sqlProjects("SELECT device.web_info.browser FROM t")).toEqual([
         "device",
      ]);
   });
});

/** A dry run's query statistics, as `CatalogIO.dryRun` hands them on. */
function stats(
   over: Partial<DryRunStatistics> = {},
): DryRunStatistics | undefined {
   return {
      statementType: "SELECT",
      referencedTables: [{ project: "p-one" }, { project: "p-two" }],
      schema: { fields: [{ name: "s", type: "STRING" }] },
      ...over,
   };
}

describe("what a dry run says a query reads", () => {
   it("names the projects of the tables it references", () => {
      expect(dryRunReads(stats())).toEqual({ projects: ["p-one", "p-two"] });
      expect(dryRunReads(stats({ referencedRoutines: [] }))).toEqual({
         projects: ["p-one", "p-two"],
      });
      expect(
         dryRunReads(
            stats({
               referencedTables: Array.from(
                  { length: MAX_REFERENCED_TABLES - 1 },
                  () => ({ project: "p-one" }),
               ),
            }),
         ),
      ).toEqual({ projects: ["p-one"] });
   });

   it("says why when it cannot name every table the query reads", () => {
      const cases: [DryRunStatistics | undefined, DryRunFallback][] = [
         [undefined, "no_statistics"],
         [stats({ statementType: "SCRIPT" }), "not_select"],
         [stats({ referencedTables: undefined }), "no_referenced_tables"],
         [stats({ referencedTables: [] }), "no_referenced_tables"],
         [
            stats({
               referencedTables: Array.from(
                  { length: MAX_REFERENCED_TABLES },
                  () => ({ project: "p-one" }),
               ),
            }),
            "too_many_tables",
         ],
         [stats({ referencedRoutines: [{ routineId: "f" }] }), "routines"],
         [stats({ referencedRoutines: "f" }), "routines"],
         [
            stats({
               referencedTables: [{ project: "p-one" }, { project: "" }],
            }),
            "table_without_project",
         ],
         [
            stats({ referencedTables: [{ project: undefined }] }),
            "table_without_project",
         ],
      ];
      for (const [s, why] of cases) expect(dryRunReads(s)).toBe(why);
   });

   it("says collated for a result field under a collation, a nested one too, whatever else it lists", () => {
      for (const fields of [
         [{ name: "s", type: "STRING", collation: "und:ci" }],
         [
            {
               name: "r",
               type: "RECORD",
               fields: [{ name: "s", type: "STRING", collation: "und:ci" }],
            },
         ],
      ]) {
         expect(dryRunReads(stats({ schema: { fields } }))).toEqual({
            collated: true,
         });
         expect(
            dryRunReads(
               stats({ schema: { fields }, referencedRoutines: [{}] }),
            ),
         ).toEqual({ collated: true });
      }
      // No collation, an empty one, and BigQuery's 'NULL' each name none.
      for (const collation of [undefined, "", "NULL"]) {
         expect(
            dryRunReads(
               stats({
                  schema: {
                     fields: [{ name: "s", type: "STRING", collation }],
                  },
               }),
            ),
         ).toEqual({ projects: ["p-one", "p-two"] });
      }
   });
});
