// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * {@link TablePath}'s catalog readings, one table per rule: a path an author
 * wrote read strictly, each part as its dialect's catalog stores it
 * (`catalogParse`, `named`, `settingName`), and a written path split
 * leniently (`segments`). The per-dialect rules are data in quoting.ts
 * (`TABLE_PATH_RULES`); a change to any row here is a behaviour change.
 */

import { describe, expect, it } from "bun:test";
import { TablePath } from "./quoting";

const values = (path: string, dialect: string) =>
   TablePath.catalogParse(path, dialect)?.map((p) => p.value);

describe("TablePath.catalogParse", () => {
   it.each([
      // Snowflake: a bare part upper-cased, a quoted part exact, dots and all.
      ["snowflake", "db.sch.t", ["DB", "SCH", "T"]],
      ["snowflake", " db . sch . t ", ["DB", "SCH", "T"]],
      [
         "snowflake",
         'analytics."My.Schema".orders',
         ["ANALYTICS", "My.Schema", "ORDERS"],
      ],
      ["snowflake", '"a.b".c', ["a.b", "C"]],
      ["snowflake", '"a""b"', ['a"b']],
      ["snowflake", "_x$1.y", ["_X$1", "Y"]],
      // Databricks: every part lower-cased, quoted or not; a backtick part whole.
      ["databricks", "Main.Sales.Orders", ["main", "sales", "orders"]],
      ["databricks", "`my.cat`.`Sales`.t", ["my.cat", "sales", "t"]],
      // Trino: as written, a doubled quote one quote, a quoted dot kept.
      ["trino", "Cat.Sch.T", ["Cat", "Sch", "T"]],
      ["trino", '"my.cat".s."a""b"', ["my.cat", "s", 'a"b']],
      // SQL Server: Malloy's reading, a bracketed or quoted part whole.
      ["sqlserver", "sales.dbo.orders", ["sales", "dbo", "orders"]],
      ["sqlserver", "[my.db].dbo.orders", ["my.db", "dbo", "orders"]],
      ["sqlserver", '"my.db".[a]]b].t', ["my.db", "a]b", "t"]],
      ["sqlserver", "[a.b].t", ["a.b", "t"]],
      // Postgres: a bare part lower-cased.
      ["postgres", 'Public."Orders"', ["public", "Orders"]],
   ])("%s reads %s as %j", (dialect, path, parts) => {
      expect(values(path, dialect)).toEqual(parts);
   });

   it("marks which parts were quoted", () => {
      expect(
         TablePath.catalogParse('"a""b".s.t', "snowflake")?.map((p) => [
            p.value,
            p.quoted,
         ]),
      ).toEqual([
         ['a"b', true],
         ["S", false],
         ["T", false],
      ]);
   });

   it.each([
      ["snowflake", "my-db.s.t"],
      ["snowflake", "1db.s.t"],
      ["snowflake", '"".s.t'],
      ["snowflake", 'db."".t'],
      ["snowflake", "db.s.t-x"],
      ["snowflake", "a..b"],
      ["snowflake", "`a`.b.c"],
      ["snowflake", ""],
      ["snowflake", "a."],
      ["databricks", '"main".sales.t'],
      ["databricks", "main..t"],
      ["trino", "`c`.s.t"],
      ["trino", 's."t'],
      ["trino", "c..t"],
      ["sqlserver", "sales..orders"],
      ["sqlserver", "[sales.dbo.orders"],
   ])("%s refuses %s", (dialect, path) => {
      expect(TablePath.catalogParse(path, dialect)).toBeUndefined();
   });
});

describe("TablePath.named", () => {
   it("names a path's database, schema and table from the right", () => {
      expect(TablePath.named("s.t", "snowflake")).toEqual({
         schema: { value: "S", quoted: false },
         table: { value: "T", quoted: false },
      });
      expect(TablePath.named('d."s".t', "snowflake")).toEqual({
         database: { value: "D", quoted: false },
         schema: { value: "s", quoted: true },
         table: { value: "T", quoted: false },
      });
   });

   it("names at most three parts", () => {
      expect(TablePath.named("a.b.c.d", "snowflake")).toBeUndefined();
   });
});

describe("TablePath.settingName", () => {
   it.each([
      ["snowflake", "analytics", "ANALYTICS"],
      ["snowflake", '"Analytics"', "Analytics"],
      ["snowflake", " PUBLIC ", "PUBLIC"],
      ["snowflake", "my-db", { raw: "my-db" }],
      // A quoted name spelled like the raw form is a name, never it.
      ["snowflake", '"raw:my-db"', "raw:my-db"],
      ["databricks", "Sales", "sales"],
      ["databricks", "`Sales`", "sales"],
      ["databricks", "my-cat", { raw: "my-cat" }],
   ])("%s reads %j as %j", (dialect, value, name) => {
      expect(TablePath.settingName(value, dialect)).toEqual(name);
   });

   it.each([[""], [" "], [null], [undefined]])(
      "reads an unset or blank setting (%j) as none",
      (value) => {
         expect(TablePath.settingName(value, "snowflake")).toBeUndefined();
         expect(TablePath.settingName(value, "databricks")).toBeUndefined();
      },
   );
});

describe("TablePath.segments", () => {
   it.each([
      // BigQuery: backticks dropped, a domain-scoped project ID one segment.
      ["standardsql", "example.com:proj.ds", ["example.com:proj", "ds"]],
      [
         "standardsql",
         "`example.com:proj`.ds.t",
         ["example.com:proj", "ds", "t"],
      ],
      ["standardsql", "`p-1.ds.t`", ["p-1", "ds", "t"]],
      ["standardsql", "example.com:proj", ["example.com:proj"]],
      ["standardsql", "ds.t", ["ds", "t"]],
      // No dialect's rules, and every other dialect: split on every dot.
      ["", "lake.main.t", ["lake", "main", "t"]],
      ["", "a..b", ["a", "", "b"]],
      ["", "`p`.d:x.t", ["`p`", "d:x", "t"]],
      ["duckdb", "example.com:proj.ds", ["example", "com:proj", "ds"]],
   ])("%s splits %s into %j", (dialect, path, segments) => {
      expect(TablePath.segments(path, dialect)).toEqual(segments);
   });
});
