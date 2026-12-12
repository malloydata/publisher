// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `driverStatements`: the statements the raw-SQL route tries, in order, for a
 * caller's statement. Postgres wraps a statement that returns rows in
 * `row_to_json`, in a subquery or a top-level CTE, and runs anything else as
 * sent. Every other dialect runs the statement as sent. The real-Postgres
 * behavior is in tests/integration/connection_sql.
 */

import { describe, expect, it } from "bun:test";
import { driverStatements } from "./warehouse_sql";

/** The subquery wrapper around `inner`, as the route sends it. */
const subquery = (inner: string) =>
   `SELECT row_to_json(__p.*) AS "row" FROM (\n${inner}\n) AS __p`;
/** The top-level CTE wrapper around `inner`, as the route sends it. */
const cte = (inner: string) =>
   `WITH __p AS (\n${inner}\n) SELECT row_to_json(__p.*) AS "row" FROM __p`;

const pg = (sql: string) => driverStatements("postgres", sql);

describe("driverStatements on Postgres", () => {
   it("tries a statement that can sit in a subquery wrapped, then as sent", () => {
      for (const sql of [
         "SELECT 1 AS x",
         "WITH a AS (SELECT 1 AS y) SELECT y FROM a",
         "VALUES (1), (2)",
         "TABLE t",
      ]) {
         expect(pg(sql)).toEqual([subquery(sql), sql]);
      }
   });

   it("tries a statement that cannot sit in a subquery only as sent", () => {
      // Wrapped, each would be a rejected round trip before the real one.
      for (const sql of [
         "CREATE TABLE t (id int)",
         "INSERT INTO t VALUES (1)",
         "UPDATE t SET id = 2",
         "DELETE FROM t",
         "DROP TABLE t",
         "SET search_path = x",
         "SHOW search_path",
         "EXPLAIN SELECT 1",
         "INSERT INTO t (returning_count) VALUES (1)",
      ]) {
         expect(pg(sql)).toEqual([sql]);
      }
   });

   it("tries a write with RETURNING in a top-level CTE, then as sent", () => {
      for (const sql of [
         "INSERT INTO t VALUES (1) RETURNING id",
         "UPDATE t SET id = 2 RETURNING id",
         "DELETE FROM t RETURNING id",
         "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE RETURNING t.id",
      ]) {
         expect(pg(sql)).toEqual([cte(sql), sql]);
      }
   });

   it("tries a WITH with RETURNING in a subquery, then a CTE, then as sent", () => {
      const sql =
         "WITH v AS (SELECT 3 AS id) INSERT INTO t SELECT id FROM v RETURNING id";
      expect(pg(sql)).toEqual([subquery(sql), cte(sql), sql]);
   });

   it("does not try a SELECT that mentions RETURNING in a CTE", () => {
      const sql = "SELECT 'returning' AS word";
      expect(pg(sql)).toEqual([subquery(sql), sql]);
   });

   it("reads the first keyword past leading comments and parentheses", () => {
      for (const sql of [
         "-- a note\nSELECT 1",
         "/* a note */ SELECT 1",
         "  \n\t-- one\n/* two\n three */  SELECT 1",
         "(SELECT 1) UNION (SELECT 2)",
         "((VALUES (1)))",
      ]) {
         expect(pg(sql)).toEqual([subquery(sql), sql]);
      }
      expect(pg("-- a note\nCREATE TABLE t (id int)")).toEqual([
         "-- a note\nCREATE TABLE t (id int)",
      ]);
      expect(pg("/* a note */ INSERT INTO t VALUES (1) RETURNING id")).toEqual([
         cte("/* a note */ INSERT INTO t VALUES (1) RETURNING id"),
         "/* a note */ INSERT INTO t VALUES (1) RETURNING id",
      ]);
   });

   it("reads keywords in any case", () => {
      expect(pg("select 1")).toEqual([subquery("select 1"), "select 1"]);
      expect(pg("insert into t values (1) returning id")).toEqual([
         cte("insert into t values (1) returning id"),
         "insert into t values (1) returning id",
      ]);
      expect(pg("create table t (id int)")).toEqual([
         "create table t (id int)",
      ]);
   });

   it("drops trailing semicolons and whitespace inside a wrapper", () => {
      expect(pg("SELECT 1 ;; \n ")).toEqual([
         subquery("SELECT 1"),
         "SELECT 1 ;; \n ",
      ]);
      expect(pg("INSERT INTO t VALUES (1) RETURNING id;\n")).toEqual([
         cte("INSERT INTO t VALUES (1) RETURNING id"),
         "INSERT INTO t VALUES (1) RETURNING id;\n",
      ]);
   });

   it("keeps a trailing line comment on its own line, inside the wrapper", () => {
      const sql = "SELECT 1 -- note";
      const [wrapped] = pg(sql);
      expect(wrapped).toBe(subquery(sql));
      // The closing parenthesis is on the next line, past the comment.
      expect(wrapped).toContain("-- note\n) AS __p");
   });
});

describe("driverStatements on other dialects", () => {
   it("tries every statement only as sent", () => {
      for (const dialect of ["duckdb", "standardsql", "snowflake", "trino"]) {
         for (const sql of [
            "SELECT 1 AS x",
            "WITH a AS (SELECT 1) SELECT * FROM a",
            "INSERT INTO t VALUES (1) RETURNING id",
            "CREATE TABLE t (id int)",
         ]) {
            expect({ dialect, tries: driverStatements(dialect, sql) }).toEqual({
               dialect,
               tries: [sql],
            });
         }
      }
   });
});
