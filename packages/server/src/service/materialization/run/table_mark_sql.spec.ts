// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { sqlString } from "./warehouse_sql";
import { sqlOf } from "./sql";

import {
   parseOwnedTableComment,
   startsAsOwnedTableMark,
} from "./table_mark_sql";

const relationProbeSql = (segments: string[], dialect: string) =>
   sqlOf(dialect).relationProbe(segments, dialect);

/**
 * The SQL of the mark Publisher reads: the relation probe the `name=`
 * ownership check runs, per dialect; string literals; and the strict reading
 * of the ownership mark.
 */

describe("string literals per dialect", () => {
   it("escapes the quote as each dialect reads it", () => {
      expect(sqlString(`a'b`, "duckdb")).toBe(`'a''b'`);
      expect(sqlString(`a'b`, "postgres")).toBe(`'a''b'`);
      expect(sqlString(`a'b\\`, "standardsql")).toBe(`'a\\'b\\\\'`);
      expect(sqlString(`a'b\\`, "databricks")).toBe(`'a\\'b\\\\'`);
      expect(sqlString(`a'b\\`, "snowflake")).toBe(`'a''b\\\\'`);
      expect(sqlString(`a'b`, "sqlserver")).toBe(`N'a''b'`);
      expect(sqlString(`a'b`, "trino")).toBe(`'a''b'`);
   });
});

describe("which dialects the shared probe reads", () => {
   it("every dialect that can read a relation's comment back, and no other", () => {
      for (const dialect of [
         "duckdb",
         "postgres",
         "standardsql",
         "snowflake",
         "databricks",
         "trino",
         "sqlserver",
      ]) {
         expect(() => relationProbeSql(["s", "v"], dialect)).not.toThrow();
      }
      for (const dialect of ["mysql", "presto", "unknown"]) {
         expect(() => relationProbeSql(["v"], dialect)).toThrow(Error);
      }
   });
});

describe("the ownership mark", () => {
   it("is read strictly, and never from an earlier release's view mark", () => {
      expect(
         parseOwnedTableComment("malloy-publisher:table owner=env%2Fpkg"),
      ).toBe("env/pkg");
      expect(
         parseOwnedTableComment(
            "malloy-publisher:name-view owner=env%2Fpkg target=t",
         ),
      ).toBeUndefined();
   });

   it("is told by its prefix where the rest cannot be read", () => {
      const mark = "malloy-publisher:table owner=env%2Fpkg";
      for (const comment of [
         mark,
         `"${mark}"`,
         `${mark} later=1`,
         `${mark} build=v9.x`,
         "malloy-publisher:table owner=%",
      ]) {
         expect(startsAsOwnedTableMark(comment)).toBe(true);
      }
      for (const comment of [null, "", "a note", `see ${mark}`]) {
         expect(startsAsOwnedTableMark(comment)).toBe(false);
      }
   });
});

describe("probing what holds a name, per dialect", () => {
   it("DuckDB: views and tables, case-insensitively, by catalog or schema", () => {
      const sql = relationProbeSql(["lake", "v"], "duckdb");
      expect(sql).toContain("FROM duckdb_views() WHERE NOT internal");
      expect(sql).toContain("FROM duckdb_tables()");
      expect(sql).toContain(
         "(lower(database_name) = lower('lake') AND schema_name = 'main')",
      );
      expect(sql).toContain(
         "(database_name = current_database() AND lower(schema_name) = lower('lake'))",
      );
      expect(relationProbeSql(["v"], "duckdb")).toContain(
         "schema_name = current_schema()",
      );
      expect(relationProbeSql(["c", "s", "v"], "duckdb")).toContain(
         "lower(database_name) = lower('c') AND lower(schema_name) = lower('s')",
      );
   });

   it("Postgres: to_regclass over the quoted path", () => {
      expect(relationProbeSql(["s", "v"], "postgres")).toContain(
         `WHERE c.oid = to_regclass('"s"."v"')`,
      );
   });

   it("BigQuery: the dataset's INFORMATION_SCHEMA, and only a dataset-qualified name", () => {
      const sql = relationProbeSql(["my-proj", "ds", "v"], "standardsql");
      expect(sql).toContain(
         "FROM `my-proj`.`ds`.INFORMATION_SCHEMA.TABLES t LEFT JOIN `my-proj`.`ds`.INFORMATION_SCHEMA.TABLE_OPTIONS o",
      );
      expect(sql).toContain("WHERE t.table_name = 'v'");
      expect(() => relationProbeSql(["v"], "standardsql")).toThrow(Error);
   });

   it("Snowflake: exact case, in the named database's INFORMATION_SCHEMA", () => {
      expect(relationProbeSql(["DB", "S", "v"], "snowflake")).toBe(
         `SELECT TABLE_TYPE AS "kind", COMMENT AS "comment", ` +
            `TABLE_CATALOG AS "location_database", TABLE_SCHEMA AS "location_schema", TABLE_NAME AS "location_name" FROM "DB".INFORMATION_SCHEMA.TABLES ` +
            `WHERE TABLE_SCHEMA = 'S' AND TABLE_NAME = 'v'`,
      );
      expect(relationProbeSql(["v"], "snowflake")).toContain(
         "TABLE_SCHEMA = CURRENT_SCHEMA()",
      );
   });

   it("Databricks and Trino: lower-cased names", () => {
      expect(relationProbeSql(["c", "S", "V"], "databricks")).toBe(
         "SELECT table_type AS kind, comment, " +
            "table_catalog AS location_database, table_schema AS location_schema, table_name AS location_name FROM `c`.information_schema.tables " +
            "WHERE table_schema = lower('S') AND table_name = lower('V')",
      );
      expect(relationProbeSql(["V"], "databricks")).toContain(
         "table_schema = current_schema()",
      );
      const trino = relationProbeSql(["S", "V"], "trino");
      expect(trino).toContain("FROM information_schema.tables t");
      expect(trino).toContain("LEFT JOIN system.metadata.table_comments c");
      expect(trino).toContain("t.table_schema = lower('S')");
   });

   it("SQL Server: the object and its MS_Description", () => {
      const sql = relationProbeSql(["dbo", "v"], "sqlserver");
      expect(sql).toContain(`WHERE o.object_id = OBJECT_ID(N'"dbo"."v"')`);
      expect(sql).toContain("ep.name = N'MS_Description'");
   });
});
