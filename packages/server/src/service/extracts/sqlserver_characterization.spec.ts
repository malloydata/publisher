// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The SQL Server describe against a real SQL Server (2022): what
 * `sp_describe_first_result_set` reports for every type and collation the
 * describe maps, the rules the mapping stands on (trailing spaces ignored
 * under every collation, `_BIN2` included; nothing of the caller's text
 * executes), and the whole judged description of a query over them.
 *
 * Also the evidence for `naiveWatermarkExact` on SQL Server: a naive
 * watermark literal, as `watermarkLiteralSql` writes it, compares with a
 * `datetime2` column as written, whatever the server's own time zone (run
 * the server under a zone other than UTC), the session's LANGUAGE or
 * DATEFORMAT, or the driver's `useUTC`, since the literal travels as text in
 * the batch and SQL Server has no session time zone.
 *
 * Opt-in: set SQLSERVER_TEST_HOST (and SQLSERVER_TEST_PORT,
 * SQLSERVER_TEST_USER, SQLSERVER_TEST_PASSWORD) to a server the test may
 * create and drop a database on; a Developer edition container will do.
 */

import { SQLServerConnection } from "@malloydata/db-sqlserver";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { watermarkLiteralSql } from "../materialization/run/warehouse_sql";
import { describeExtractColumns } from "./describe_extract";
import { sqlserverDescribeBatch } from "./sqlserver_describe";

const host = process.env.SQLSERVER_TEST_HOST;

describe.skipIf(!host)("SQL Server describe, live", () => {
   const db = `extract_describe_${Math.random().toString(36).slice(2, 8)}`;
   const config = {
      server: host,
      port: Number(process.env.SQLSERVER_TEST_PORT ?? 1433),
      user: process.env.SQLSERVER_TEST_USER ?? "sa",
      password: process.env.SQLSERVER_TEST_PASSWORD,
      trustServerCertificate: true,
   };
   let admin: SQLServerConnection;
   let origin: SQLServerConnection;

   const rows = async (c: SQLServerConnection, sql: string) =>
      (await c.runSQL(sql)).rows as Record<string, unknown>[];

   beforeAll(async () => {
      admin = new SQLServerConnection("admin", {
         ...config,
         database: "master",
      });
      await admin.runSQL(
         `CREATE DATABASE [${db}] COLLATE SQL_Latin1_General_CP1_CI_AS`,
      );
      origin = new SQLServerConnection("mssql", { ...config, database: db });
      await origin.runSQL(`CREATE TABLE dbo.typed (
         b bit, ti tinyint, si smallint, i int, bi bigint,
         d0 decimal(12,0), d38 decimal(38,0), d decimal(12,2), n numeric(38,10),
         m money, sm smallmoney, f float, r real,
         dt date, dtm datetime, sdt smalldatetime, dt2 datetime2, dt2_3 datetime2(3), dto datetimeoffset,
         c char(4), vc varchar(20), nc nchar(4), nvc nvarchar(max),
         vc_bin2 varchar(20) COLLATE Latin1_General_100_BIN2,
         nvc_cs nvarchar(20) COLLATE Latin1_General_100_CS_AS_KS_WS_SC_UTF8,
         nvc_140 nvarchar(20) COLLATE Japanese_XJIS_140_CS_AS,
         g uniqueidentifier, t time, x xml, vb varbinary(16), rv rowversion,
         geo geography, h hierarchyid, sv sql_variant
      )`);
      await origin.runSQL("CREATE TABLE dbo.witness (n int)");
   });

   afterAll(async () => {
      await origin?.close();
      await admin?.runSQL(
         `ALTER DATABASE [${db}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [${db}]`,
      );
      await admin?.close();
   });

   it("reports each type and collation as the mapping reads them", async () => {
      const described = await rows(
         origin,
         sqlserverDescribeBatch("SELECT * FROM dbo.typed"),
      );
      expect(
         Object.fromEntries(
            described.map((r) => [
               r.name,
               [r.system_type_name, r.collation_name],
            ]),
         ),
      ).toEqual({
         b: ["bit", null],
         ti: ["tinyint", null],
         si: ["smallint", null],
         i: ["int", null],
         bi: ["bigint", null],
         d0: ["decimal(12,0)", null],
         d38: ["decimal(38,0)", null],
         d: ["decimal(12,2)", null],
         n: ["numeric(38,10)", null],
         m: ["money", null],
         sm: ["smallmoney", null],
         f: ["float", null],
         r: ["real", null],
         dt: ["date", null],
         dtm: ["datetime", null],
         sdt: ["smalldatetime", null],
         dt2: ["datetime2(7)", null],
         dt2_3: ["datetime2(3)", null],
         dto: ["datetimeoffset(7)", null],
         c: ["char(4)", "SQL_Latin1_General_CP1_CI_AS"],
         vc: ["varchar(20)", "SQL_Latin1_General_CP1_CI_AS"],
         nc: ["nchar(4)", "SQL_Latin1_General_CP1_CI_AS"],
         nvc: ["nvarchar(max)", "SQL_Latin1_General_CP1_CI_AS"],
         vc_bin2: ["varchar(20)", "Latin1_General_100_BIN2"],
         nvc_cs: ["nvarchar(20)", "Latin1_General_100_CS_AS_KS_WS_SC_UTF8"],
         nvc_140: ["nvarchar(20)", "Japanese_XJIS_140_CS_AS"],
         g: ["uniqueidentifier", null],
         t: ["time(7)", null],
         x: ["xml", null],
         vb: ["varbinary(16)", null],
         rv: ["timestamp", null],
         geo: ["geography", null],
         h: ["hierarchyid", null],
         sv: ["sql_variant", null],
      });
   });

   it("derives a computed column's collation, and an aggregate's type", async () => {
      const described = await rows(
         origin,
         sqlserverDescribeBatch(
            "SELECT UPPER(vc) AS u, vc_bin2 + 'x' AS cat, SUM(d) AS s, AVG(n) AS a, COUNT_BIG(*) AS k FROM dbo.typed GROUP BY vc, vc_bin2",
         ),
      );
      expect(
         described.map((r) => [r.name, r.system_type_name, r.collation_name]),
      ).toEqual([
         ["u", "varchar(20)", "SQL_Latin1_General_CP1_CI_AS"],
         ["cat", "varchar(21)", "Latin1_General_100_BIN2"],
         ["s", "decimal(38,2)", null],
         ["a", "numeric(38,10)", null],
         ["k", "bigint", null],
      ]);
   });

   it("ignores trailing spaces under every collation, BIN2 included", async () => {
      const [row] = await rows(
         origin,
         `SELECT
            CASE WHEN 'a' = 'a ' COLLATE Latin1_General_100_BIN2 THEN 1 ELSE 0 END AS bin2,
            CASE WHEN N'a' = N'a ' COLLATE Latin1_General_100_CS_AS_KS_WS_SC_UTF8 THEN 1 ELSE 0 END AS cs,
            CASE WHEN 'A' = 'a' THEN 1 ELSE 0 END AS ci,
            (SELECT COUNT(DISTINCT v COLLATE Latin1_General_100_BIN2) FROM (VALUES ('a'), ('a ')) AS t(v)) AS bin2_groups`,
      );
      expect(row).toEqual({ bin2: 1, cs: 1, ci: 1, bin2_groups: 1 });
   });

   it("executes nothing of the described batch", async () => {
      await rows(
         origin,
         sqlserverDescribeBatch(
            "SELECT 1 AS one; INSERT INTO dbo.witness VALUES (1); DROP TABLE dbo.typed",
         ),
      );
      const [count] = await rows(
         origin,
         "SELECT COUNT(*) AS n FROM dbo.witness",
      );
      expect(count).toEqual({ n: 0 });
      const [typed] = await rows(
         origin,
         "SELECT COUNT(*) AS n FROM sys.tables WHERE name = 'typed'",
      );
      expect(typed).toEqual({ n: 1 });
   });

   it("refuses a batch SQL Server cannot describe", async () => {
      const description = await describeExtractColumns(origin, {
         sql: "SELECT * FROM dbo.missing_table",
         columns: [],
      });
      expect(description.findings.map((f) => f.code)).toEqual([
         "extract-origin-unreachable",
      ]);
      expect(description.findings[0].message).toContain("missing_table");
   });

   it("judges every column of the typed table", async () => {
      const description = await describeExtractColumns(
         origin,
         { sql: "SELECT * FROM dbo.typed", columns: [] },
         { exactCompare: ["c", "vc", "nc", "nvc", "vc_bin2", "nvc_cs"] },
      );
      expect(
         Object.fromEntries(
            description.columns.map((c) => [c.name, c.duckdbType ?? null]),
         ),
      ).toEqual({
         b: "INTEGER",
         ti: "INTEGER",
         si: "INTEGER",
         i: "INTEGER",
         bi: "BIGINT",
         d0: "BIGINT",
         d38: "DECIMAL(38,0)",
         d: "DECIMAL(12,2)",
         n: "DECIMAL(38,10)",
         m: "DECIMAL(19,4)",
         sm: "DECIMAL(10,4)",
         f: "DOUBLE",
         r: "FLOAT",
         dt: "DATE",
         dtm: null,
         sdt: "TIMESTAMP",
         dt2: "TIMESTAMP",
         dt2_3: "TIMESTAMP",
         dto: "TIMESTAMP WITH TIME ZONE",
         c: "VARCHAR",
         vc: "VARCHAR",
         nc: "VARCHAR",
         nvc: "VARCHAR",
         vc_bin2: "VARCHAR",
         nvc_cs: "VARCHAR",
         nvc_140: null,
         g: null,
         t: null,
         x: null,
         vb: null,
         rv: null,
         geo: null,
         h: null,
         sv: null,
      });
      expect(
         description.findings.map((f) => [f.location.column, f.code]),
      ).toEqual([
         ["dtm", "extract-type-unmapped"],
         ["nvc_140", "extract-collation-unacknowledged"],
         ["g", "extract-type-unmapped"],
         ["t", "extract-type-unmapped"],
         ["x", "extract-type-unmapped"],
         ["vb", "extract-type-unmapped"],
         ["rv", "extract-type-unmapped"],
         ["geo", "extract-type-unmapped"],
         ["h", "extract-type-unmapped"],
         ["sv", "extract-type-unmapped"],
      ]);
   });

   it("compares a naive watermark literal with a datetime2 column as written, under any zone, language, date format or useUTC", async () => {
      await origin.runSQL(
         "CREATE TABLE dbo.marks (id int, at datetime2(7)); INSERT INTO dbo.marks VALUES (1, '2026-01-05T00:00:00'), (2, '2026-01-05T00:00:00.0000010'), (3, '2026-01-04T23:59:59.9999990'), (4, '2026-02-01T13:00:00.1234560')",
      );
      const literal = watermarkLiteralSql(
         "timestamp",
         "2026-01-05 00:00:00.000001",
         "sqlserver",
      );
      expect(literal).toBe(
         "CAST('2026-01-05 00:00:00.000001' AS datetime2(7))",
      );
      const bounded = (prefix: string) =>
         `${prefix} SELECT (SELECT STRING_AGG(CAST(id AS varchar(4)), ',') WITHIN GROUP (ORDER BY id) FROM dbo.marks WHERE at >= ${literal}) AS ids, CONVERT(varchar(33), ${literal}, 126) AS parsed, CONVERT(varchar(33), CAST('2026-02-01 13:00:00' AS datetime2(7)), 126) AS later`;
      const expected = {
         ids: "2,4",
         parsed: "2026-01-05T00:00:00.0000010",
         later: "2026-02-01T13:00:00",
      };
      // The server runs under a zone other than UTC, which nothing reads.
      const [zone] = await rows(
         origin,
         "SELECT DATEDIFF(minute, SYSUTCDATETIME(), SYSDATETIME()) AS offset_minutes, CURRENT_TIMEZONE() AS zone",
      );
      expect(zone.offset_minutes).not.toBe(0);
      for (const prefix of [
         "",
         "SET LANGUAGE French; SET DATEFORMAT dmy;",
         "SET LANGUAGE us_english; SET DATEFORMAT ydm;",
         "SET LANGUAGE Japanese; SET DATEFORMAT myd;",
      ]) {
         expect(await rows(origin, bounded(prefix))).toEqual([expected]);
      }
      // The connector's own driver, with each useUTC: the connector pins it
      // to true, and the literal is batch text, which no Date conversion
      // touches.
      const driver = "mssql";
      const mssql = (await import(driver)) as {
         ConnectionPool: new (config: unknown) => {
            connect(): Promise<{
               request(): {
                  query(sql: string): Promise<{ recordset: unknown[] }>;
               };
               close(): Promise<void>;
            }>;
         };
      };
      for (const useUTC of [true, false]) {
         const pool = await new mssql.ConnectionPool({
            server: config.server!,
            port: config.port,
            user: config.user,
            password: config.password,
            database: db,
            options: { trustServerCertificate: true, useUTC },
         }).connect();
         try {
            const result = await pool.request().query(bounded(""));
            expect(result.recordset).toEqual([expected]);
         } finally {
            await pool.close();
         }
      }
   });

   it("parses a watermark literal to the 100 nanoseconds, and orders the digits a microsecond mark cannot hold", async () => {
      const [row] = await rows(
         origin,
         `SELECT
            CONVERT(varchar(33), ${watermarkLiteralSql("timestamp", "2026-01-05 00:00:00.1234567", "sqlserver")}, 126) AS seven,
            CASE WHEN CAST('2026-01-05 00:00:00.1234567' AS datetime2(7)) >= ${watermarkLiteralSql("timestamp", "2026-01-05 00:00:00.123456", "sqlserver")} THEN 1 ELSE 0 END AS past_mark,
            CONVERT(varchar(40), ${watermarkLiteralSql("timestamptz", "2026-01-05 00:00:00.123456", "sqlserver")}, 126) AS zoned,
            CONVERT(varchar(10), ${watermarkLiteralSql("date", "2026-01-05", "sqlserver")}, 23) AS day`,
      );
      expect(row).toEqual({
         seven: "2026-01-05T00:00:00.1234567",
         past_mark: 1,
         zoned: "2026-01-05T00:00:00.1234560+00:00",
         day: "2026-01-05",
      });
   });
});
