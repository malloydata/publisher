// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A BigQuery table path, placed: its projects, its dataset and its name, as
 * Malloy writes it, a domain-scoped project ID (`example.com:proj`)
 * included; what a dry run says of a query's result; the canary each
 * connection's dry runs are held to; and a result column's collation, by
 * path, from the recorded dry runs
 * (`test_helpers/bigquery_dry_run_fixtures.json`).
 */

import { describe, expect, it } from "bun:test";
import {
   bqPathSegments,
   canaryPassed,
   dryRunResult,
   MAX_REFERENCED_TABLES,
   placeTable,
} from "./bigquery";
import type { DryRunStatistics } from "./catalog_io";
import { bigqueryResultIdentity, type DryRunGap } from "../../domain/collation";
import recordedDryRuns from "../../../../test_helpers/bigquery_dry_run_fixtures.json";

/** A recorded job's statistics, as `CatalogIO.dryRun` hands them on. */
function recorded(name: string): DryRunStatistics {
   const job = (
      recordedDryRuns.jobs as unknown as Record<
         string,
         {
            metadata: {
               statistics: {
                  query: {
                     referencedTables?: {
                        projectId: string;
                        datasetId: string;
                        tableId: string;
                     }[];
                  } & Record<string, unknown>;
               };
            };
         }
      >
   )[name];
   const q = job.metadata.statistics.query;
   return {
      ...q,
      ...(q.referencedTables
         ? {
              referencedTables: q.referencedTables.map((t) => ({
                 project: t.projectId,
                 dataset: t.datasetId,
                 table: t.tableId,
              })),
           }
         : {}),
   } as DryRunStatistics;
}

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
});

/** A dry run's query statistics, as `CatalogIO.dryRun` hands them on. */
function stats(
   over: Partial<DryRunStatistics> = {},
): DryRunStatistics | undefined {
   return {
      statementType: "SELECT",
      referencedTables: [
         { project: "p-one", dataset: "d", table: "t" },
         { project: "p-two", dataset: "d", table: "u" },
      ],
      schema: { fields: [{ name: "s", type: "STRING" }] },
      ...over,
   };
}

describe("what a dry run says of a query's result", () => {
   it("names each table it references, and keeps the result schema", () => {
      expect(dryRunResult(stats())).toEqual({
         schema: { fields: [{ name: "s", type: "STRING" }] },
         tables: [
            { project: "p-one", dataset: "d", table: "t" },
            { project: "p-two", dataset: "d", table: "u" },
         ],
      });
      expect(dryRunResult(stats({ referencedRoutines: [] }))).not.toBeTypeOf(
         "string",
      );
      expect(dryRunResult(recorded("customerProbe"))).toEqual({
         schema: recorded("customerProbe").schema,
         tables: [
            {
               project: "bigquery-public-data",
               dataset: "samples",
               table: "shakespeare",
            },
         ],
      });
   });

   it("says why when it cannot name every table the query reads", () => {
      const cases: [DryRunStatistics | undefined, DryRunGap][] = [
         [undefined, "no_statistics"],
         [stats({ statementType: "SCRIPT" }), "not_select"],
         [recorded("script"), "not_select"],
         [stats({ referencedTables: undefined }), "no_referenced_tables"],
         [stats({ referencedTables: [] }), "no_referenced_tables"],
         [
            stats({
               referencedTables: Array.from(
                  { length: MAX_REFERENCED_TABLES },
                  () => ({ project: "p", dataset: "d", table: "t" }),
               ),
            }),
            "too_many_tables",
         ],
         [recorded("fiftyOneTables"), "too_many_tables"],
         [stats({ referencedRoutines: [{ routineId: "f" }] }), "routines"],
         [stats({ referencedRoutines: "f" }), "routines"],
         [recorded("routine"), "routines"],
         [
            stats({ referencedTables: [{ project: "p", dataset: "d" }] }),
            "table_without_name",
         ],
         [
            stats({
               referencedTables: [{ project: "", dataset: "d", table: "t" }],
            }),
            "table_without_name",
         ],
      ];
      for (const [s, why] of cases) expect(dryRunResult(s)).toBe(why);
   });
});

describe("the canary a connection's dry runs are held to", () => {
   it("passes on the recorded canary: the collated literal under und:ci, the plain one under none", () => {
      expect(canaryPassed(recorded("canary"))).toBe(true);
   });

   it("fails when a dry run reports no collation, or the plain literal under one", () => {
      const fields = (c?: string, b?: string) => ({
         statementType: "SELECT",
         schema: {
            fields: [
               { name: "c", type: "STRING", ...(c ? { collation: c } : {}) },
               { name: "b", type: "STRING", ...(b ? { collation: b } : {}) },
            ],
         },
      });
      expect(canaryPassed(fields())).toBe(false);
      expect(canaryPassed(fields("und:ci", "und:ci"))).toBe(false);
      expect(canaryPassed(fields("", undefined))).toBe(false);
      expect(canaryPassed(undefined)).toBe(false);
      expect(canaryPassed({ statementType: "SELECT" })).toBe(false);
   });
});

describe("a dry run's result column, by path", () => {
   it("reads a COLLATE'd output column as its collation and its sibling as binary (recorded)", () => {
      const schema = recorded("collateProbe").schema;
      expect(bigqueryResultIdentity(schema, ["probe_value_0"])).toBe(
         "bigquery:und:ci",
      );
      expect(bigqueryResultIdentity(schema, ["probe_value_1"])).toBe("binary");
   });

   it("judges a record by its members, never by itself (recorded)", () => {
      const schema = recorded("structSource").schema;
      // BigQuery reports the record itself under no collation.
      expect(
         (schema as { fields: { name: string; collation?: string }[] })
            .fields[0].collation,
      ).toBeUndefined();
      expect(bigqueryResultIdentity(schema, ["rec", "s"])).toBe(
         "bigquery:und:ci",
      );
      expect(bigqueryResultIdentity(schema, ["rec", "p"])).toBe("binary");
      expect(bigqueryResultIdentity(schema, ["rec"])).toBe("bigquery:und:ci");
      expect(bigqueryResultIdentity(schema, ["corpus"])).toBe("binary");
   });

   it("matches a name case-blind only when one name does, and reads a missing one as undefined", () => {
      const schema = {
         fields: [
            { name: "Word", collation: "" },
            { name: "a", collation: "NULL" },
            { name: "A", collation: "und:ci" },
         ],
      };
      expect(bigqueryResultIdentity(schema, ["word"])).toBe("binary");
      expect(bigqueryResultIdentity(schema, ["a"])).toBe("binary");
      expect(bigqueryResultIdentity(schema, ["A"])).toBe("bigquery:und:ci");
      // An exact name wins; two that fold to the asked name, neither.
      expect(
         bigqueryResultIdentity({ fields: [{ name: "x" }, { name: "X" }] }, [
            "x",
         ]),
      ).toBe("binary");
      expect(
         bigqueryResultIdentity({ fields: [{ name: "Xy" }, { name: "XY" }] }, [
            "xy",
         ]),
      ).toBeUndefined();
      expect(bigqueryResultIdentity(schema, ["missing"])).toBeUndefined();
      expect(
         bigqueryResultIdentity(schema, ["Word", "deeper"]),
      ).toBeUndefined();
      expect(bigqueryResultIdentity(undefined, ["word"])).toBeUndefined();
   });
});
