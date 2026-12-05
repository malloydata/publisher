// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The SQL Server describe over a stand-in connection that answers
 * `sp_describe_first_result_set` with rows recorded from SQL Server 2022
 * (sqlserver_characterization.spec.ts checks them against a live server).
 */

import type { Connection } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { describeExtractColumns } from "./describe_extract";
import {
   sqlserverCollationComparison,
   sqlserverDescribeBatch,
   type SqlServerDescribedRow,
} from "./sqlserver_describe";

/** A SQL Server connection that records each batch and answers `rows`. */
function connection(rows: SqlServerDescribedRow[] | Error) {
   const sent: string[] = [];
   const c = {
      name: "mssql",
      dialectName: "sqlserver",
      canStream: () => true,
      async *runSQLStream(sql: string) {
         sent.push(sql);
         if (rows instanceof Error) throw rows;
         for (const r of rows) yield r as unknown as Record<string, unknown>;
      },
   };
   return { c: c as unknown as Connection, sent };
}

const row = (
   name: string,
   system_type_name: string,
   collation_name: string | null = null,
): SqlServerDescribedRow => ({
   name,
   system_type_name,
   collation_name,
   error_number: null,
   error_message: null,
});

describe("SQL Server describe", () => {
   it("sends the caller's SQL only as sp_describe_first_result_set's literal", async () => {
      const { c, sent } = connection([row("id", "int")]);
      await describeExtractColumns(c, {
         sql: "SELECT N'it''s' AS id",
         columns: [],
      });
      expect(sent).toEqual([
         "EXEC sys.sp_describe_first_result_set @tsql = N'SELECT N''it''''s'' AS id', @params = NULL, @browse_information_mode = 0",
      ]);
      expect(sent[0]).toBe(sqlserverDescribeBatch("SELECT N'it''s' AS id"));
   });

   it("maps each type so Malloy types the copy as it types the origin", async () => {
      const { c } = connection([
         row("b", "bit"),
         row("i", "int"),
         row("bi", "bigint"),
         row("d0", "decimal(12,0)"),
         row("d38", "decimal(38,0)"),
         row("d", "decimal(12,2)"),
         row("m", "money"),
         row("sm", "smallmoney"),
         row("f", "float"),
         row("r", "real"),
         row("dt", "date"),
         row("dt2", "datetime2(7)"),
         row("dto", "datetimeoffset(7)"),
      ]);
      const description = await describeExtractColumns(c, {
         sql: "SELECT 1",
         columns: [],
      });
      expect(description.findings).toEqual([]);
      expect(
         description.columns.map((col) => [col.name, col.duckdbType]),
      ).toEqual([
         ["b", "INTEGER"],
         ["i", "INTEGER"],
         ["bi", "BIGINT"],
         ["d0", "BIGINT"],
         ["d38", "DECIMAL(38,0)"],
         ["d", "DECIMAL(12,2)"],
         ["m", "DECIMAL(19,4)"],
         ["sm", "DECIMAL(10,4)"],
         ["f", "DOUBLE"],
         ["r", "FLOAT"],
         ["dt", "DATE"],
         ["dt2", "TIMESTAMP"],
         ["dto", "TIMESTAMP WITH TIME ZONE"],
      ]);
   });

   it("refuses text until it is declared exact, naming what its collation ignores", async () => {
      const { c } = connection([
         row("name", "nvarchar(50)", "SQL_Latin1_General_CP1_CI_AS"),
         row("code", "varchar(10)", "Latin1_General_100_BIN2"),
      ]);
      const refused = await describeExtractColumns(c, {
         sql: "SELECT 1",
         columns: [],
      });
      expect(refused.findings.map((f) => [f.code, f.location.column])).toEqual([
         ["extract-collation-unacknowledged", "name"],
         ["extract-collation-unacknowledged", "code"],
      ]);
      const accepted = await describeExtractColumns(
         c,
         { sql: "SELECT 1", columns: [] },
         { exactCompare: ["name", "code"] },
      );
      expect(accepted.findings).toEqual([]);
      expect(accepted.columns.map((col) => col.duckdbType)).toEqual([
         "VARCHAR",
         "VARCHAR",
      ]);
   });

   it("refuses the types no DuckDB type holds as Malloy reads them, with a cast where one spells it", async () => {
      const { c } = connection([
         row("dtm", "datetime"),
         row("g", "uniqueidentifier"),
         row("t", "time(7)"),
         row("vb", "varbinary(16)"),
         row("geo", "geography"),
      ]);
      const description = await describeExtractColumns(c, {
         sql: "SELECT 1",
         columns: [],
      });
      expect(
         description.findings.map((f) => [
            f.location.column,
            f.code,
            f.fix.flatMap((x) =>
               x.edits.map((e) => ("expression" in e ? e.expression : e.kind)),
            ),
         ]),
      ).toEqual([
         ["dtm", "extract-type-unmapped", ['dtm::"datetime2(3)"']],
         ["g", "extract-type-unmapped", ['g::"nvarchar(max)"']],
         ["t", "extract-type-unmapped", ['t::"nvarchar(max)"']],
         ["vb", "extract-type-unmapped", []],
         ["geo", "extract-type-unmapped", []],
      ]);
   });

   it("is unreachable when SQL Server cannot describe the batch", async () => {
      const { c } = connection(new Error("Invalid object name 'dbo.missing'."));
      const description = await describeExtractColumns(c, {
         sql: "SELECT * FROM dbo.missing",
         columns: [],
      });
      expect(description.findings.map((f) => f.code)).toEqual([
         "extract-origin-unreachable",
      ]);
      expect(description.findings[0].message).toContain("dbo.missing");
   });
});

describe("sqlserverCollationComparison", () => {
   it.each([
      [
         "SQL_Latin1_General_CP1_CI_AS",
         "case-insensitive, kana-insensitive, width-insensitive, ignoring trailing spaces",
      ],
      ["Latin1_General_100_BIN2", "ignoring trailing spaces"],
      ["Latin1_General_100_BIN2_UTF8", "ignoring trailing spaces"],
      ["Latin1_General_100_CS_AS_KS_WS_SC_UTF8", "ignoring trailing spaces"],
      [
         "Latin1_General_100_CI_AI",
         "case-insensitive, accent-insensitive, kana-insensitive, width-insensitive, ignoring trailing spaces",
      ],
      [
         "Japanese_XJIS_140_CS_AS",
         "kana-insensitive, width-insensitive, insensitive to variation selectors, ignoring trailing spaces",
      ],
   ])("%s compares differently for equality", (name, axes) => {
      expect(sqlserverCollationComparison(name)).toEqual({
         kind: "equality",
         reason: `compares under the collation '${name}' (${axes})`,
      });
   });

   it("reads a name it does not know, or none, as unknown", () => {
      expect(sqlserverCollationComparison("Klingon").kind).toBe("unknown");
      expect(sqlserverCollationComparison(null).kind).toBe("unknown");
   });
});
