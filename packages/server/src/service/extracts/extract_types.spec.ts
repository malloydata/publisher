// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   type DescribedColumn,
   duckdbTypeOf,
   judgeExtractColumns,
   type OriginType,
} from "./extract_types";

const CTX = {
   connectionName: "pg",
   file: "orders.malloy",
   query: "orders_extract",
   bytewise: [] as string[],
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
   it("writes lists and structs as DuckDB does, quoting a member name only when it must", () => {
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
      ).toBe('STRUCT(zip VARCHAR, "Line One" BIGINT)[]');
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
   it("refuses equality-changing and unknown text until bytewise= lists the path, and notes a sort-order change", () => {
      const columns: DescribedColumn[] = [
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
               "orders_extract.city orders by en_US on pg, by bytes extracted",
            query: "orders_extract",
            path: "city",
         },
      ]);
      expect(refused.findings[0].fix).toEqual([
         {
            requiresConfirmation: true,
            note: "extracted, the column compares byte for byte; a filter, a grouping, a join or an access gate over it may answer differently",
            edits: [
               {
                  kind: "add_bytewise",
                  query: "orders_extract",
                  value: ["name"],
               },
            ],
         },
      ]);
      expect(refused.findings[1].message).toBe(
         "could not determine how orders_extract.note compares on pg (the read failed); confirm it is safe to compare exactly",
      );
      expect(refused.columns.map((c) => c.duckdbType)).toEqual([
         undefined,
         undefined,
         "VARCHAR",
         undefined,
      ]);

      const acknowledged = judgeExtractColumns(columns, {
         ...CTX,
         bytewise: ["name", "note", "tags[]"],
      });
      expect(acknowledged.findings).toEqual([]);
      expect(acknowledged.notices.map((n) => n.path)).toEqual(["city"]);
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
            query: "orders_extract",
            column: "a",
            expression: '(amount * 2)::"numeric(38,9)"',
         },
         {
            kind: "set_query_column",
            query: "orders_extract",
            column: "b",
            expression: 'amount.avg()::"numeric(38,9)"',
         },
         {
            kind: "set_query_column",
            query: "orders_extract",
            column: "c",
            expression: 'c::"text"',
         },
      ]);
      expect(d.findings.every((f) => f.fix[0].requiresConfirmation)).toBe(true);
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
               query: "orders_extract",
               column: "r.i",
            },
            fix: [
               {
                  requiresConfirmation: true,
                  note: "adds the member as its own column, r_i; it does not remove r, which still refuses the extract until it is taken out of the query",
                  edits: [
                     {
                        kind: "set_query_column",
                        query: "orders_extract",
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
               query: "orders_extract",
               column: "items[].bn",
            },
            why: 'an extract must hold every value exactly; no edit can cast a member inside an array: cast it in the origin\'s SQL (::"NUMERIC"), or leave items out of the query; rounds to 9 decimal places at the origin',
            fix: [],
         }),
      ]);
   });
});
