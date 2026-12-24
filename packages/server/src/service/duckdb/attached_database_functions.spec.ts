// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Raw SQL on a DuckDB connection reads an attached database through its
 * tables: a call of the functions the database's extension registers is
 * refused, however it is written, and a table, column, alias or catalog whose
 * name merely starts like one is not.
 */

import { describe, expect, it } from "bun:test";
import { BadRequestError } from "../../errors";
import { refusedOnLockedInstance } from "./duckdb_lockdown";
import { assertSingleSelect } from "./single_select";

const check = (sql: string) =>
   assertSingleSelect("db", sql, "locked-down DuckDB connection");

describe("raw SQL calling an attached database's extension functions", () => {
   it.each([
      ["snowflake_query", "SELECT * FROM snowflake_query('SELECT 1', 's')"],
      ["bigquery_query", "SELECT * FROM bigquery_query('p', 'SELECT 1')"],
      ["bigquery_execute", "SELECT * FROM bigquery_execute('p', 'SELECT 1')"],
      ["bigquery_scan", "SELECT * FROM bigquery_scan('p.d.t')"],
      ["bigquery_jobs", "SELECT * FROM bigquery_jobs('p')"],
      ["bigquery_load", "SELECT * FROM bigquery_load('p', 'd.t')"],
      ["bigquery_extract", "SELECT * FROM bigquery_extract('p', 'd.t')"],
      ["bigquery_attach", "SELECT * FROM bigquery_attach('d')"],
      ["mysql_query", "SELECT * FROM mysql_query('m', 'SELECT 1')"],
      ["mysql_execute", "SELECT * FROM mysql_execute('m', 'SELECT 1')"],
      ["mssql_exec", "SELECT mssql_exec('m', 'SELECT 1')"],
      ["mssql_scan", "SELECT * FROM mssql_scan('m', 'SELECT 1')"],
      ["sqlite_query", "SELECT * FROM sqlite_query('s', 'SELECT 1')"],
      ["get_md_token", "SELECT * FROM get_md_token()"],
      ["md_access_tokens", "SELECT * FROM md_access_tokens()"],
      ["md_remote_table_function", "FROM md_remote_table_function('f')"],
      ["md_run_flight", "SELECT * FROM md_run_flight('f')"],
      ["md_drop_database", "SELECT * FROM md_drop_database('d')"],
      ["md_recent_queries", "SELECT * FROM md_recent_queries()"],
      ["md_list_buckets_for_secret", "FROM md_list_buckets_for_secret('s')"],
      ["__md_force_detach", "SELECT * FROM __md_force_detach('a', 'b')"],
      ["motherduck_some_future_fn", "SELECT motherduck_some_future_fn()"],
      ["snowflake_some_future_fn", "SELECT snowflake_some_future_fn('x')"],
   ])("refuses %s with a 400 naming it", async (name, sql) => {
      const refused = check(sql);
      await expect(refused).rejects.toBeInstanceOf(BadRequestError);
      await expect(refused).rejects.toThrow(`may not name '${name}'`);
   });

   it.each([
      ["quoted", `SELECT * FROM "bigquery_query"('p', 'SELECT 1')`],
      ["mixed case", "SELECT * FROM BigQuery_Query('p', 'SELECT 1')"],
      ["quoted, mixed case", `FROM "BIGQUERY_query" ('p', 'SELECT 1')`],
      ["qualified", "FROM system.main.bigquery_query('p', 'SELECT 1')"],
      ["quoted parts", `FROM "system"."main"."bigquery_query"('p', 'S')`],
      ["a comment before its bracket", "FROM bigquery_query/* c */('p', 'S')"],
      ["a line break before its bracket", "FROM bigquery_query\n('p', 'S')"],
      [
         "a subquery",
         "SELECT (SELECT count(*) FROM (FROM bigquery_query('p', 'S')))",
      ],
      [
         "a CTE",
         "WITH a AS MATERIALIZED (FROM bigquery_query('p', 'S')) FROM a",
      ],
      ["a join", "FROM range(1) r, LATERAL bigquery_query('p', 'S') q"],
      ["a scalar position", "SELECT bigquery_query('p', 'S') AS q"],
      ["a WHERE clause", "SELECT 1 WHERE bigquery_query('p', 'S') = 1"],
      ["a method call", "SELECT ('p').bigquery_query('S') AS q"],
      ["a UNION arm", "SELECT 1 UNION ALL FROM bigquery_query('p', 'S')"],
   ])("refuses it written as %s", async (_label, sql) => {
      await expect(check(sql)).rejects.toThrow("bigquery_query");
   });

   // They plan or bind the SQL text they are given.
   it.each([
      ["json_serialize_plan", "SELECT json_serialize_plan('SELECT 1')"],
      [
         "json_serialize_plan",
         "SELECT json_serialize_plan(q) FROM (VALUES ('SEL' || 'ECT 1')) t(q)",
      ],
      [
         "json_serialize_plan",
         "SELECT main.\"JSON_Serialize_Plan\"('SELECT 1', optimize := true)",
      ],
      ["try_bind", "SELECT * FROM try_bind('SELECT 1')"],
      ["try_bind", "SELECT * FROM try_bind('SEL' || 'ECT 1')"],
      ["try_bind", "FROM main.\"Try_Bind\" /* c */ ('SELECT 1')"],
   ])("refuses %s: %p", async (name, sql) => {
      await expect(check(sql)).rejects.toThrow(`may not name '${name}'`);
   });

   // They change the parser of the whole instance.
   it.each([
      ["enable_peg_parser", "SELECT * FROM enable_peg_parser()"],
      ["disable_peg_parser", 'FROM main."Disable_PEG_Parser" /* c */ ()'],
   ])("refuses %s: %p", async (name, sql) => {
      await expect(check(sql)).rejects.toThrow(`may not name '${name}'`);
   });

   it.each([
      "SELECT * FROM bigquery_prod.sales.orders",
      "SELECT snowflake_id, md_user, mysql_host FROM lake.main.orders",
      "SELECT 1 AS bigquery_query",
      "SELECT * FROM sqlite_scan('f.db', 't')",
      "SELECT * FROM t WHERE source = 'snowflake_query (x86)'",
      "WITH md_files(id) AS (SELECT 1) SELECT * FROM md_files",
      "SELECT 1 -- from mysql_events (by day)",
      "SELECT md5('a') AS digest",
   ])("lets %p through: it calls none of them", async (sql) => {
      await check(sql);
   });

   // A statement DuckDB does not serialize is read as text alone.
   it.each([
      "CREATE TABLE t AS SELECT * FROM snowflake_query('SELECT 1', 's')",
      "CALL bigquery_execute('p', 'SELECT 1')",
      "CALL mysql_execute('m', 'SELECT 1')",
      "CALL try_bind('SELECT 1')",
      "CALL enable_peg_parser()",
      "PRAGMA disable_peg_parser",
      "PRAGMA print_md_token",
      "PRAGMA md_connect",
   ])("a locked instance refuses %p", (sql) => {
      expect(refusedOnLockedInstance(sql)).toBeDefined();
   });
});
