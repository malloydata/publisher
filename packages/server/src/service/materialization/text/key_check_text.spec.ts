// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { keyCheckPipeline } from "./key_check_text";

describe("an inlined join_one's check text", () => {
   it("writes one column exactly as a single key always has (its digest holds)", () => {
      const golden = `spend -> {
  where: dt is not null
  group_by: dt
  aggregate: matches is count()
  having: matches > 1
  limit: 1
}`;
      expect(keyCheckPipeline("inline_join_one", "spend", "dt")).toBe(golden);
      expect(keyCheckPipeline("inline_join_one", "spend", ["dt"])).toBe(golden);
      // One column named `matches` is left as it was, for the same reason.
      expect(keyCheckPipeline("inline_join_one", "spend", ["matches"])).toBe(
         keyCheckPipeline("inline_join_one", "spend", "matches"),
      );
   });

   it("groups several columns, leaving out a combination with any NULL", () => {
      expect(keyCheckPipeline("inline_join_one", "spend", ["dt", "campaign"]))
         .toBe(`spend -> {
  where: dt is not null and campaign is not null
  group_by: dt, campaign
  aggregate: matches is count()
  having: matches > 1
  limit: 1
}`);
   });

   it("names its count so no key column is", () => {
      expect(
         keyCheckPipeline("inline_join_one", "s", ["dt", "matches"]),
      ).toContain("aggregate: matches__check is count()");
      expect(
         keyCheckPipeline("inline_join_one", "s", [
            "Matches",
            "matches__check",
         ]),
      ).toContain("aggregate: matches__check_2 is count()");
   });

   it("refuses no column", () => {
      expect(() => keyCheckPipeline("inline_join_one", "s", [])).toThrow();
   });
});

/**
 * Every dialect Publisher builds on compiles the tuple check to a plain
 * GROUP BY over the columns with one IS NOT NULL each: no tuple or struct,
 * no NULL-safe comparison, nothing a dialect groups otherwise than `=`.
 */
describe("the tuple check, compiled per dialect", () => {
   const DIALECTS = [
      "standardsql",
      "snowflake",
      "postgres",
      "duckdb",
      "mysql",
      "trino",
      "presto",
      "databricks",
   ];
   const FIELDS = [
      { name: "dt", type: "date" },
      { name: "campaign", type: "string" },
      { name: "cost", type: "number", numberType: "float" },
   ];

   function connection(dialect: string) {
      return {
         name: "w",
         dialectName: dialect,
         isPool: () => false,
         canPersist: () => false,
         canStream: () => false,
         getDigest: () => `digest-${dialect}`,
         fetchSchemaForTables: async (tables: Record<string, string>) => ({
            schemas: Object.fromEntries(
               Object.entries(tables).map(([key, tablePath]) => [
                  key,
                  {
                     type: "table",
                     name: key,
                     tablePath,
                     dialect,
                     connection: "w",
                     fields: FIELDS,
                  },
               ]),
            ),
            errors: {},
         }),
         fetchSchemaForSQLStruct: async () => ({ error: "unused" }),
         runSQL: async () => ({ rows: [], totalRows: 0 }),
         close: async () => {},
      };
   }

   for (const dialect of DIALECTS) {
      it(dialect, async () => {
         const url = testFileURL("k", "m.malloy");
         const runtime = new Runtime({
            urlReader: new InMemoryURLReader(
               new Map([
                  [
                     url,
                     `source: spend is w.table('ads.spend')\nrun: ${keyCheckPipeline(
                        "inline_join_one",
                        "spend",
                        ["dt", "campaign"],
                     )}\n`,
                  ],
               ]),
            ),
            connections: new FixedConnectionMap(
               new Map([["w", connection(dialect) as never]]),
               "w",
            ),
         });
         const sql = await runtime
            .loadModel(new URL(url))
            .loadFinalQuery()
            .getSQL();
         const flat = sql.replace(/\s+/g, " ").toUpperCase();
         expect(flat).not.toContain("DISTINCT (");
         expect(flat).not.toContain("ROW(");
         expect(flat).not.toContain("STRUCT(");
         expect(flat).not.toContain("IS NOT DISTINCT FROM");
         expect(flat).not.toContain("<=>");
         expect(flat.match(/ IS NOT NULL/g)?.length).toBe(2);
         expect(flat).toMatch(/GROUP BY 1,\s?2/);
         expect(flat).toMatch(/HAVING \(?COUNT\(1\)\)?>1/);
      });
   }
});
