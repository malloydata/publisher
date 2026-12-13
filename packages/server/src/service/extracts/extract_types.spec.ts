// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBInstance } from "@duckdb/node-api";
import { describe, expect, it } from "bun:test";
import {
   type OriginColumn,
   duckdbTypeOf,
   judgeExtractColumns,
   type OriginType,
} from "./extract_types";

const CTX = {
   connectionName: "pg",
   file: "orders.malloy",
   target: { queryName: "orders_extract" },
   exactCompare: [] as string[],
};

const text = (
   kind: "bytewise" | "equality" | "unknown" | "order",
): OriginType => ({
   kind: "scalar",
   origin: "text",
   duckdb: "VARCHAR",
   text:
      kind === "bytewise"
         ? { kind }
         : kind === "order"
           ? { kind, collation: "en_US" }
           : {
                kind,
                reason: kind === "equality" ? "is citext" : "the read failed",
             },
});

describe("duckdbTypeOf", () => {
   it("writes lists and structs as DuckDB does, quoting every member name", () => {
      expect(
         duckdbTypeOf({
            kind: "list",
            origin: "addr[]",
            element: {
               kind: "struct",
               origin: "addr",
               fields: [
                  { name: "zip", type: text("bytewise") },
                  {
                     name: "Line One",
                     type: { kind: "scalar", origin: "int8", duckdb: "BIGINT" },
                  },
               ],
            },
         }),
      ).toBe('STRUCT("zip" VARCHAR, "Line One" BIGINT)[]');
   });

   it("writes a struct whose members are reserved words or mixed case as DDL DuckDB reads back", async () => {
      const type = duckdbTypeOf({
         kind: "struct",
         origin: "rec",
         fields: [
            {
               name: "order",
               type: { kind: "scalar", origin: "int8", duckdb: "BIGINT" },
            },
            { name: "select", type: text("bytewise") },
            {
               name: "Mixed",
               type: { kind: "scalar", origin: "bool", duckdb: "BOOLEAN" },
            },
         ],
      });
      expect(type).toBe(
         'STRUCT("order" BIGINT, "select" VARCHAR, "Mixed" BOOLEAN)',
      );
      const instance = await DuckDBInstance.create(":memory:");
      const c = await instance.connect();
      try {
         await c.run(`CREATE TABLE t (r ${type})`);
         await c.run(
            `INSERT INTO t VALUES ({'order': 1, 'select': 'a', 'Mixed': true})`,
         );
         const row = await c.runAndReadAll(
            "SELECT to_json(r)::VARCHAR AS j FROM t",
         );
         expect(row.getRowObjectsJson()[0].j).toBe(
            '{"order":1,"select":"a","Mixed":true}',
         );
      } finally {
         c.closeSync();
         instance.closeSync();
      }
   });

   it("has no type when any member is unmapped", () => {
      expect(
         duckdbTypeOf({
            kind: "struct",
            origin: "r",
            fields: [
               { name: "i", type: { kind: "unmapped", origin: "interval" } },
            ],
         }),
      ).toBeUndefined();
   });
});

describe("judgeExtractColumns", () => {
   it('refuses equality-changing and unknown text until its column is declared compare="exact", and notes a sort-order change', () => {
      const columns: OriginColumn[] = [
         { name: "name", type: text("equality") },
         { name: "note", type: text("unknown") },
         { name: "city", type: text("order") },
         {
            name: "tags",
            type: {
               kind: "list",
               origin: "citext[]",
               element: text("equality"),
            },
         },
      ];
      const refused = judgeExtractColumns(columns, CTX);
      expect(
         refused.findings.map((f) => [f.code, f.severity, f.location.column]),
      ).toEqual([
         ["extract-collation-unacknowledged", "error", "name"],
         ["extract-collation-unacknowledged", "error", "note"],
         ["extract-collation-unacknowledged", "error", "tags[]"],
      ]);
      // A sort-order change refuses nothing: a notice, never a finding.
      expect(refused.notices).toEqual([
         {
            code: "extract-collation-order",
            message:
               "orders_extract.city orders by en_US on pg; its stored copy compares exactly, in codepoint order",
            why: "equality is unchanged; order_by, min, max and range filters over it can differ",
            queryName: "orders_extract",
            path: "city",
         },
      ]);
      expect(refused.findings[0].fix).toEqual([
         {
            requiresConfirmation: true,
            note: "the stored copy compares the column exactly; a filter, a grouping, a join or an access gate over it may answer differently",
            edits: [
               {
                  kind: "set_column_compare",
                  queryName: "orders_extract",
                  column: "name",
                  value: "exact",
               },
            ],
         },
      ]);
      expect(refused.findings[0].message).toBe(
         `orders_extract.name is citext on pg, so 'Acme' = 'ACME' may hold there; the stored copy compares exactly, where 'Acme' != 'ACME'. Declare #(column) compare="exact" on name to accept that`,
      );
      expect(refused.findings[1].message).toBe(
         'could not determine how orders_extract.note compares on pg (the read failed); declare #(column) compare="exact" on note if it may compare exactly',
      );
      // An array's declaration is on the column; the fix names it.
      expect(refused.findings[2].fix[0].edits).toEqual([
         {
            kind: "set_column_compare",
            queryName: "orders_extract",
            column: "tags",
            value: "exact",
         },
      ]);
      expect(refused.columns.map((c) => c.duckdbType)).toEqual([
         undefined,
         undefined,
         "VARCHAR",
         undefined,
      ]);

      const acknowledged = judgeExtractColumns(columns, {
         ...CTX,
         exactCompare: ["name", "note", "tags"],
      });
      expect(acknowledged.findings).toEqual([]);
      expect(acknowledged.notices.map((n) => n.path)).toEqual(["city"]);
      // A column declared exact has acknowledged its order too: no notice.
      const all = judgeExtractColumns(columns, {
         ...CTX,
         exactCompare: ["name", "note", "tags", "city"],
      });
      expect(all.notices).toEqual([]);
      expect(acknowledged.columns.map((c) => c.duckdbType)).toEqual([
         "VARCHAR",
         "VARCHAR",
         "VARCHAR",
         "VARCHAR[]",
      ]);
   });

   it("fixes a top-level column with a cast on its Malloy text, parenthesized when it is an expression", () => {
      const d = judgeExtractColumns(
         [
            {
               name: "a",
               code: "amount * 2",
               type: { kind: "unconstrained", origin: "numeric", reason: "x" },
            },
            {
               name: "b",
               code: "amount.avg()",
               type: { kind: "unconstrained", origin: "numeric", reason: "x" },
            },
            {
               name: "c",
               type: {
                  kind: "unmapped",
                  origin: "interval",
                  fix: { cast: '::"text"', changesValues: true },
               },
            },
         ],
         CTX,
      );
      expect(d.findings.map((f) => f.fix[0].edits[0])).toEqual([
         {
            kind: "set_query_column",
            queryName: "orders_extract",
            column: "a",
            expression: '(amount * 2)::"numeric(38,9)"',
         },
         {
            kind: "set_query_column",
            queryName: "orders_extract",
            column: "b",
            expression: 'amount.avg()::"numeric(38,9)"',
         },
         {
            kind: "set_query_column",
            queryName: "orders_extract",
            column: "c",
            expression: 'c::"text"',
         },
      ]);
      expect(d.findings.every((f) => f.fix[0].requiresConfirmation)).toBe(true);
   });

   it("writes a column name a cast fixes as Malloy reads it: quoted when it is no bare name", () => {
      const d = judgeExtractColumns(
         ["order date", "select", "plain"].map((name) => ({
            name,
            type: {
               kind: "unmapped" as const,
               origin: "interval",
               fix: { cast: '::"text"', changesValues: true },
            },
         })),
         CTX,
      );
      expect(
         d.findings.map((f) => {
            const edit = f.fix[0].edits[0];
            return edit.kind === "set_query_column" ? edit.expression : "";
         }),
      ).toEqual(['`order date`::"text"', '`select`::"text"', 'plain::"text"']);
   });

   it("fixes a nested member by selecting it as its own column, cast", () => {
      const d = judgeExtractColumns(
         [
            {
               name: "r",
               type: {
                  kind: "struct",
                  origin: "r",
                  fields: [
                     {
                        name: "i",
                        type: {
                           kind: "unmapped",
                           origin: "interval",
                           fix: { cast: '::"text"', changesValues: true },
                        },
                     },
                  ],
               },
            },
         ],
         CTX,
      );
      expect(d.findings).toEqual([
         expect.objectContaining({
            code: "extract-type-unmapped",
            location: {
               file: "orders.malloy",
               queryName: "orders_extract",
               column: "r.i",
            },
            fix: [
               {
                  requiresConfirmation: true,
                  note: "adds the member as its own column, r_i; it does not remove r, which still refuses the extract until it is taken out of the query",
                  edits: [
                     {
                        kind: "set_query_column",
                        queryName: "orders_extract",
                        column: "r_i",
                        expression: 'r.i::"text"',
                     },
                  ],
               },
            ],
         }),
      ]);
   });

   it("gives an unmapped member inside an array no fix, with the advice in why", () => {
      const d = judgeExtractColumns(
         [
            {
               name: "items",
               type: {
                  kind: "list",
                  origin: "ARRAY<STRUCT<bn BIGNUMERIC>>",
                  element: {
                     kind: "struct",
                     origin: "STRUCT<bn BIGNUMERIC>",
                     fields: [
                        {
                           name: "bn",
                           type: {
                              kind: "unmapped",
                              origin: "BIGNUMERIC",
                              fix: {
                                 cast: '::"NUMERIC"',
                                 changesValues: true,
                                 note: "rounds to 9 decimal places at the origin",
                              },
                           },
                        },
                     ],
                  },
               },
            },
         ],
         CTX,
      );
      expect(d.findings).toEqual([
         expect.objectContaining({
            code: "extract-type-unmapped",
            location: {
               file: "orders.malloy",
               queryName: "orders_extract",
               column: "items[].bn",
            },
            why: 'an extract must hold every value exactly; no edit can cast a member inside an array: cast it in the origin\'s SQL (::"NUMERIC"), or leave items out of the query; rounds to 9 decimal places at the origin',
            fix: [],
         }),
      ]);
   });

   it("points char(n) inside a list at the origin's SQL, not at compare=exact", () => {
      const d = judgeExtractColumns(
         [
            {
               name: "codes",
               type: {
                  kind: "list",
                  origin: "character(3)[]",
                  element: {
                     kind: "scalar",
                     origin: "character(3)",
                     duckdb: "VARCHAR",
                     text: {
                        kind: "equality",
                        reason:
                           "is character(3), which ignores trailing spaces when it compares",
                     },
                     textCast: { cast: '::"text"', changesValues: true },
                  },
               },
            },
         ],
         CTX,
      );
      expect(d.findings[0].message).toContain(
         "cast its values to text in the origin's SQL, or leave codes out of the query",
      );
      expect(d.findings[0].message).not.toContain("Declare");
      expect(d.findings[0].fix).toEqual([]);
   });

   it("names a view's target as sourceName and viewName, and writes it s -> v", () => {
      const d = judgeExtractColumns(
         [
            { name: "name", type: text("equality") },
            { name: "city", type: text("order") },
         ],
         {
            connectionName: "pg",
            target: { sourceName: "orders", viewName: "by_name" },
            exactCompare: [],
         },
      );
      expect(d.findings[0].location).toEqual({
         sourceName: "orders",
         viewName: "by_name",
         column: "name",
      });
      expect(d.findings[0].message).toStartWith(
         "orders -> by_name.name is citext",
      );
      expect(d.findings[0].fix[0].edits).toEqual([
         {
            kind: "set_column_compare",
            sourceName: "orders",
            viewName: "by_name",
            column: "name",
            value: "exact",
         },
      ]);
      expect(d.notices[0]).toMatchObject({
         sourceName: "orders",
         viewName: "by_name",
         path: "city",
      });
   });
});

describe("what the Snowflake and DuckDB describes add", () => {
   it("refuses a punctuation-insensitive leaf even when its column is declared exact, with no fix", () => {
      const d = judgeExtractColumns(
         [
            {
               name: "pi",
               type: {
                  kind: "scalar",
                  origin: "VARCHAR",
                  duckdb: "VARCHAR",
                  text: { kind: "unsupported", collation: "en-pi" },
               },
            },
         ],
         { ...CTX, exactCompare: ["pi"] },
      );
      expect(d.findings.map((f) => [f.code, f.fix])).toEqual([
         ["extract-collation-unsupported", []],
      ]);
      expect(d.columns[0].duckdbType).toBeUndefined();
   });

   it("writes a template cast in place of a suffix cast, at the top, for a member, and in advice", () => {
      const geo = {
         kind: "unmapped" as const,
         origin: "GEOGRAPHY",
         fix: {
            cast: "st_aswkt",
            template: "st_aswkt!string({})",
            changesValues: true,
         },
      };
      const d = judgeExtractColumns(
         [
            { name: "g", code: "place", type: geo },
            {
               name: "r",
               type: {
                  kind: "struct",
                  origin: "r",
                  fields: [{ name: "g", type: geo }],
               },
            },
            { name: "a", type: { kind: "list", origin: "a", element: geo } },
         ],
         CTX,
      );
      const expressions = d.findings.flatMap((f) =>
         f.fix.flatMap((x) =>
            x.edits.map((e) =>
               e.kind === "set_query_column" ? e.expression : "",
            ),
         ),
      );
      expect(expressions).toEqual([
         "st_aswkt!string(place)",
         "st_aswkt!string(r.g)",
      ]);
      expect(d.findings[2].why).toContain(
         "cast it in the origin's SQL (st_aswkt!string({}))",
      );
   });

   it("writes a column's code into a template as written, never as a replacement pattern", () => {
      const d = judgeExtractColumns(
         [
            {
               name: "g",
               code: "a$&b$1",
               type: {
                  kind: "unmapped",
                  origin: "GEOGRAPHY",
                  fix: {
                     cast: "st_aswkt",
                     template: "st_aswkt!string({})",
                     changesValues: true,
                  },
               },
            },
         ],
         CTX,
      );
      expect(d.findings[0].fix[0].edits[0]).toMatchObject({
         expression: "st_aswkt!string(a$&b$1)",
      });
   });

   it("writes a fixed-size array with its length", () => {
      expect(
         duckdbTypeOf({
            kind: "list",
            origin: "INTEGER[3]",
            size: 3,
            element: { kind: "scalar", origin: "INTEGER", duckdb: "INTEGER" },
         }),
      ).toBe("INTEGER[3]");
   });
});

describe("a describer that types a column as a 128-bit integer", () => {
   it("is refused, at any depth, with a cast to BIGINT: DuckLake holds no HUGEINT exactly", () => {
      // As any describer might: a HUGEINT at the top, a UHUGEINT in a list.
      const judged = judgeExtractColumns(
         [
            {
               name: "big",
               type: { kind: "scalar", origin: "bigint128", duckdb: "HUGEINT" },
            },
            {
               name: "bigs",
               type: {
                  kind: "list",
                  origin: "list<u128>",
                  element: {
                     kind: "scalar",
                     origin: "u128",
                     duckdb: "UHUGEINT",
                  },
               },
            },
            {
               name: "ok",
               type: { kind: "scalar", origin: "int8", duckdb: "BIGINT" },
            },
         ],
         CTX,
      );
      expect(judged.columns.map((c) => [c.name, c.duckdbType])).toEqual([
         ["big", undefined],
         ["bigs", undefined],
         ["ok", "BIGINT"],
      ]);
      expect(
         judged.findings.map((f) => [f.code, f.location.column, f.fix.length]),
      ).toEqual([
         ["extract-type-unmapped", "big", 1],
         ["extract-type-unmapped", "bigs[]", 0],
      ]);
      expect(judged.findings[0].fix[0]).toMatchObject({
         requiresConfirmation: true,
         edits: [
            {
               kind: "set_query_column",
               column: "big",
               expression: 'big::"bigint"',
            },
         ],
      });
   });
});
