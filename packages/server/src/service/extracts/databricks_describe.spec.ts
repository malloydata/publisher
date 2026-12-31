// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Databricks describe's conformance table, driven by `DESCRIBE QUERY`
 * answers in the shape Databricks documents (`col_name`, `data_type`,
 * `comment`, the type in Spark's catalog text). The same mappings run
 * against a live workspace in
 * tests/integration/extracts/databricks_origin.integration.spec.ts.
 */

import type { Connection } from "@malloydata/malloy";
import { describe, expect, it, setSystemTime } from "bun:test";
import {
   bytewise,
   describeSessionConformance,
   type FakeOrigin,
   typeTable,
} from "../../test_helpers/conformance/dialect_describe";
import {
   databricksCollationComparison,
   describeDatabricksColumns,
} from "./databricks_describe";
import { parseDatabricksType } from "../materialization/domain/databricks_type";
import {
   describeExtractColumns,
   describerRelayTable,
} from "./describe_extract";
import { DescribeDeadline } from "./describe_timeout";

/** A Databricks connection that answers every statement with `rows`, recording what it was sent. */
function databricks(
   rows: Record<string, unknown>[] | Error,
   delayMs = 0,
): FakeOrigin {
   const sent: string[] = [];
   let aborted = false;
   const connection = {
      name: "dbx",
      dialectName: "databricks",
      async runSQL(sql: string, options?: { abortSignal?: AbortSignal }) {
         sent.push(sql);
         options?.abortSignal?.addEventListener("abort", () => {
            aborted = true;
         });
         if (delayMs > 0) await new Promise((r) => setTimeout(r, delayMs));
         if (rows instanceof Error) throw rows;
         return { rows, totalRows: rows.length };
      },
   } as unknown as Connection;
   return { connection, sent: () => sent, cancelled: () => aborted };
}

const row = (col_name: string, data_type: string) => ({
   col_name,
   data_type,
   comment: null,
});

const target = { queryName: "q" } as const;

const unmapped = (type: string, fix: string[]) => ({
   native: type,
   refused: {
      message: `q.{} is ${type} on dbx; no DuckDB type holds it exactly`,
      fix,
   },
});

typeTable(
   "Databricks types as an extract stores them",
   [
      ["tinyint", "TINYINT"],
      ["smallint", "SMALLINT"],
      ["int", "INTEGER"],
      ["bigint", "BIGINT"],
      ["float", "FLOAT"],
      ["double", "DOUBLE"],
      ["boolean", "BOOLEAN"],
      ["date", "DATE"],
      ["timestamp", "TIMESTAMP"],
      ["timestamp_ntz", "TIMESTAMP"],
      ["decimal(12,2)", "DECIMAL(12,2)"],
      ["decimal(38,0)", "DECIMAL(38,0)"],
      ["decimal", "DECIMAL(10,0)"],
      { native: "string", stored: "VARCHAR", text: bytewise },
      ["varchar(10)", "VARCHAR"],
      ["array<string>", "VARCHAR[]"],
      unmapped("binary", ["hex!string({})"]),
      unmapped("map<string,int>", ["to_json!string({})"]),
      unmapped("variant", ["to_json!string({})"]),
      unmapped("geography(4326)", ["st_aswkt!string({})"]),
      unmapped("interval day to second", ['{}::"STRING"']),
      unmapped("void", ['{}::"STRING"']),
      // A type it cannot read.
      unmapped("struct<a:int", ['{}::"STRING"']),
      {
         native: "array<binary>",
         refused: {
            at: "{}[]",
            fix: [],
            why: "no edit can cast a member inside an array: cast it in the origin's SQL (hex!string({}))",
         },
      },
      {
         native: "string collate UTF8_LCASE",
         refused: {
            code: "extract-collation-unacknowledged",
            message:
               "q.{} compares under the collation UTF8_LCASE (case-insensitive) on dbx, so 'Acme' = 'ACME' may hold there; the stored copy compares exactly, where 'Acme' != 'ACME'. Declare #(column) compare=\"exact\" on {} to accept that",
            fix: ["compare=exact"],
            confirm: true,
         },
      },
      {
         // char(n) ignores trailing spaces: compare="exact" is the one fix.
         native: "char(4)",
         refused: {
            code: "extract-collation-unacknowledged",
            says: "is char(4), which ignores trailing spaces when it compares",
            fix: ["compare=exact"],
         },
      },
   ],
   (native, column) =>
      describeExtractColumns(
         databricks([row(column, native)]).connection,
         { sql: "SELECT …", columns: [{ name: column }] },
         { target },
      ),
);

describeSessionConformance("Databricks", {
   // One DESCRIBE QUERY request, closed on its own line, and nothing else.
   sends: {
      origin: databricks([row("id", "bigint")]),
      sql: "SELECT 1 AS `id` -- trailing",
      statements: ["DESCRIBE QUERY SELECT 1 AS `id` -- trailing\n"],
   },
   // Databricks refuses the request, a second statement included.
   driverError: {
      origin: databricks(
         new Error(
            "Databricks SQL error: [PARSE_SYNTAX_ERROR] Syntax error at or near ';'",
         ),
      ),
      sql: "SELECT 1; DROP TABLE t",
      message:
         "dbx could not describe q: Databricks SQL error: [PARSE_SYNTAX_ERROR] Syntax error at or near ';'",
      exact: true,
   },
   deadlines: [
      {
         title: "a request that answers late",
         origin: () => databricks([row("id", "bigint")], 200),
         timeoutMs: 20,
         message: /did not answer within/,
         cancels: true,
      },
   ],
});

describe("the Databricks describe", () => {
   it("maps arrays and structs member by member, and judges every text leaf", async () => {
      const { connection } = databricks([
         row("tags", "array<string>"),
         row(
            "items",
            "array<struct<sku:string collate UTF8_LCASE,qty:int NOT NULL,`unit price`:decimal(9,2)>>",
         ),
      ]);
      const d = await describeExtractColumns(
         connection,
         { sql: "SELECT …", columns: [] },
         { target, exactCompare: ["items"] },
      );
      expect(d.findings).toEqual([]);
      expect(d.columns.map((c) => c.duckdbType)).toEqual([
         "VARCHAR[]",
         'STRUCT("sku" VARCHAR, "qty" INTEGER, "unit price" DECIMAL(9,2))[]',
      ]);
      expect(d.columns[1].strings).toEqual([
         {
            path: "items[].sku",
            comparison: {
               kind: "equality",
               reason:
                  "compares under the collation UTF8_LCASE (case-insensitive)",
            },
            acknowledged: true,
         },
      ]);
   });

   it('binds a case-insensitive column once it is declared compare="exact"', async () => {
      const declared = await describeExtractColumns(
         databricks([row("region", "string collate UTF8_LCASE")]).connection,
         { sql: "SELECT …", columns: [{ name: "region" }] },
         { target, exactCompare: ["region"] },
      );
      expect(declared.findings).toEqual([]);
      expect(declared.columns[0].duckdbType).toBe("VARCHAR");
   });

   it("gives a locale-ordered column a notice, never a finding", async () => {
      const { connection } = databricks([
         row("name", "string collate UNICODE"),
      ]);
      const d = await describeExtractColumns(
         connection,
         { sql: "SELECT …", columns: [] },
         { target },
      );
      expect(d.findings).toEqual([]);
      expect(d.notices).toMatchObject([
         {
            code: "extract-collation-order",
            message:
               "q.name orders by the collation UNICODE on dbx; its stored copy compares exactly, in codepoint order",
            path: "name",
         },
      ]);
   });

   it("lets a proxy relay exactly the expressions its fixes write", () => {
      const table = describerRelayTable();
      expect(table.castTypes.STRING).toBe("text");
      for (const t of [
         "hex!string({})",
         "to_json!string({})",
         "st_aswkt!string({})",
      ]) {
         expect(table.templates[t]).toBe("text");
      }
   });
});

describe("Databricks type text", () => {
   it("parses nested types, quoted member names, comments and collations", () => {
      expect(
         parseDatabricksType(
            "struct<`a``b`:string collate UTF8_LCASE COMMENT 'it''s',c:map<string,array<decimal(5,1)>>>",
         ),
      ).toEqual({
         base: "struct",
         args: [],
         fields: [
            {
               name: "a`b",
               type: { base: "string", args: [], collation: "UTF8_LCASE" },
            },
            {
               name: "c",
               type: {
                  base: "map",
                  args: [],
                  key: { base: "string", args: [] },
                  value: {
                     base: "array",
                     args: [],
                     element: { base: "decimal", args: ["5", "1"] },
                  },
               },
            },
         ],
      });
      expect(
         parseDatabricksType("string collate SYSTEM.BUILTIN.UTF8_LCASE"),
      ).toEqual({
         base: "string",
         args: [],
         collation: "SYSTEM.BUILTIN.UTF8_LCASE",
      });
      expect(parseDatabricksType("array<int")).toBeUndefined();
      expect(parseDatabricksType("int int")).toBeUndefined();
   });
});

describe("Databricks collations", () => {
   const cases: [string | undefined, string][] = [
      [undefined, "bytewise"],
      ["UTF8_BINARY", "bytewise"],
      ["UTF8_BINARY_RTRIM", "equality: ignoring trailing spaces"],
      ["UTF8_LCASE", "equality: case-insensitive"],
      [
         "UTF8_LCASE_RTRIM",
         "equality: case-insensitive, ignoring trailing spaces",
      ],
      ["UNICODE", "order"],
      ["UNICODE_CS_AS", "order"],
      ["UNICODE_CI", "equality: case-insensitive"],
      ["UNICODE_CI_AI", "equality: case-insensitive, accent-insensitive"],
      ["en", "order"],
      ["en_US", "order"],
      ["sr_Cyrl_SRB_CI", "equality: case-insensitive"],
      ["cs", "order"],
      ["cs_AI", "equality: accent-insensitive"],
      ["de_CS_AS_RTRIM", "equality: ignoring trailing spaces"],
      ["system.builtin.UTF8_LCASE", "equality: case-insensitive"],
      ["UTF8_UPPER", "unknown"],
      ["UNICODE_PI", "unknown"],
   ];
   for (const [name, expected] of cases) {
      it(`${name ?? "(none)"} is ${expected}`, () => {
         const c = databricksCollationComparison(name);
         const got =
            c.kind === "equality"
               ? `equality: ${/\((.*)\)$/.exec(c.reason)?.[1]}`
               : c.kind;
         expect(got).toBe(expected);
      });
   }
});

describe("the Databricks describe's deadline", () => {
   it("cancels the statement however much of the deadline passed before it was sent", async () => {
      // The clock moves on while the statement is being sent, so the
      // deadline's rejection comes before any timer set from the time left
      // at the start: the statement is cancelled all the same.
      const deadline = new DescribeDeadline(50);
      let aborted = false;
      const connection = {
         name: "dbx",
         dialectName: "databricks",
         async runSQL(_sql: string, options?: { abortSignal?: AbortSignal }) {
            options?.abortSignal?.addEventListener("abort", () => {
               aborted = true;
            });
            setSystemTime(new Date(Date.now() + 40));
            await new Promise((r) => setTimeout(r, 300));
            return { rows: [row("id", "bigint")], totalRows: 1 };
         },
      } as unknown as Connection;
      try {
         await expect(
            describeDatabricksColumns(
               connection,
               "SELECT 1",
               new Map(),
               deadline,
            ),
         ).rejects.toThrow(/did not answer within/);
      } finally {
         setSystemTime();
      }
      expect(aborted).toBe(true);
   });
});
