// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The SQL Server describe's conformance table, over a stand-in connection
 * that answers `sp_describe_first_result_set` with rows recorded from SQL
 * Server 2022 (sqlserver_characterization.spec.ts checks them against a live
 * server).
 */

import type { Connection } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import {
   collationTable,
   describeSessionConformance,
   equality,
   type FakeOrigin,
   refused,
   typeTable,
} from "../../test_helpers/conformance/dialect_describe";
import {
   describeExtractColumns,
   describeOutputTypes,
} from "./describe_extract";
import {
   sqlserverCollationComparison,
   sqlserverDescribeBatch,
   type SqlServerDescribedRow,
} from "./sqlserver_describe";

/** A SQL Server connection that records each batch and answers `rows`. */
function connection(rows: SqlServerDescribedRow[] | Error): FakeOrigin {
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
   return { connection: c as unknown as Connection, sent: () => sent };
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

typeTable(
   "SQL Server types as an extract stores them",
   [
      ["bit", "INTEGER"],
      ["int", "INTEGER"],
      ["bigint", "BIGINT"],
      ["decimal(12,0)", "BIGINT"],
      ["decimal(38,0)", "BIGINT"],
      ["decimal(12,2)", "DECIMAL(12,2)"],
      ["money", "DECIMAL(19,4)"],
      ["smallmoney", "DECIMAL(10,4)"],
      ["float", "DOUBLE"],
      ["real", "FLOAT"],
      ["date", "DATE"],
      ["datetime2(7)", "TIMESTAMP"],
      ["datetimeoffset(7)", "TIMESTAMP WITH TIME ZONE"],
      ["datetime", refused('{}::"datetime2(3)"')],
      ["uniqueidentifier", refused('{}::"nvarchar(max)"')],
      ["time(7)", refused('{}::"nvarchar(max)"')],
      ["varbinary(16)", refused()],
      ["geography", refused()],
   ],
   (native, column) =>
      describeExtractColumns(
         connection([row(column, native)]).connection,
         { sql: "SELECT 1", columns: [] },
         { target: { queryName: "q" } },
      ),
);

describeSessionConformance("SQL Server", {
   sends: {
      origin: connection([row("id", "int")]),
      sql: "SELECT N'it''s' AS id",
      statements: [
         "EXEC sys.sp_describe_first_result_set @tsql = N'SELECT N''it''''s'' AS id', @params = NULL, @browse_information_mode = 0",
      ],
   },
   driverError: {
      origin: connection(new Error("Invalid object name 'dbo.missing'.")),
      sql: "SELECT * FROM dbo.missing",
      message: "dbo.missing",
   },
});

describe("SQL Server describe", () => {
   it("tells an SQL text's columns with no name by their place, and an extract refuses them", async () => {
      const unnamed = { ...row("", "int"), name: null };
      const { connection: mssql } = connection([row("a", "int"), unnamed]);
      const sql = "SELECT a, COUNT(*) FROM t GROUP BY a";
      expect(await describeOutputTypes(mssql, sql)).toEqual({
         columns: [{ name: "a", nativeType: "int" }],
         unnamed: [2],
      });
      const { findings } = await describeExtractColumns(mssql, {
         sql,
         columns: [],
      });
      expect(findings[0].message).toContain("a result column with no name");
   });

   it("sends the caller's SQL only as sp_describe_first_result_set's literal", () => {
      expect(sqlserverDescribeBatch("SELECT N'it''s' AS id")).toBe(
         "EXEC sys.sp_describe_first_result_set @tsql = N'SELECT N''it''''s'' AS id', @params = NULL, @browse_information_mode = 0",
      );
   });

   it("refuses text until it is declared exact, naming what its collation ignores", async () => {
      const { connection: c } = connection([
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
});

const sqlserverCollation = (name: string, axes: string) =>
   [
      name,
      equality(`compares under the collation '${name}' (${axes})`),
   ] as const;

collationTable(
   "sqlserverCollationComparison",
   [
      sqlserverCollation(
         "SQL_Latin1_General_CP1_CI_AS",
         "case-insensitive, kana-insensitive, width-insensitive, ignoring trailing spaces",
      ),
      sqlserverCollation("Latin1_General_100_BIN2", "ignoring trailing spaces"),
      sqlserverCollation(
         "Latin1_General_100_BIN2_UTF8",
         "ignoring trailing spaces",
      ),
      sqlserverCollation(
         "Latin1_General_100_CS_AS_KS_WS_SC_UTF8",
         "ignoring trailing spaces",
      ),
      sqlserverCollation(
         "Latin1_General_100_CI_AI",
         "case-insensitive, accent-insensitive, kana-insensitive, width-insensitive, ignoring trailing spaces",
      ),
      sqlserverCollation(
         "Japanese_XJIS_140_CS_AS",
         "kana-insensitive, width-insensitive, insensitive to variation selectors, ignoring trailing spaces",
      ),
   ],
   sqlserverCollationComparison,
);

describe("sqlserverCollationComparison, past the table", () => {
   it("reads a name it does not know, or none, as unknown", () => {
      expect(sqlserverCollationComparison("Klingon").kind).toBe("unknown");
      expect(sqlserverCollationComparison(null).kind).toBe("unknown");
   });
});
