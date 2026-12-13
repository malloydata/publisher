// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Databricks describe, driven by `DESCRIBE QUERY` answers in the shape
 * Databricks documents (`col_name`, `data_type`, `comment`, the type in
 * Spark's catalog text). The same mappings run against a live workspace in
 * tests/integration/extracts/databricks_origin.integration.spec.ts.
 */

import type { Connection } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { databricksCollationComparison } from "./databricks_describe";
import { parseDatabricksType } from "./databricks_type";
import {
   describeExtractColumns,
   describerRelayTable,
} from "./describe_extract";

/** A Databricks connection that answers every statement with `rows`, recording what it was sent. */
function databricks(
   rows: Record<string, unknown>[] | Error,
   delayMs = 0,
): { connection: Connection; sent: string[]; aborted: () => boolean } {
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
   return { connection, sent, aborted: () => aborted };
}

const row = (col_name: string, data_type: string) => ({
   col_name,
   data_type,
   comment: null,
});

const target = { queryName: "q" } as const;

describe("the Databricks describe", () => {
   it("sends the extract query as one DESCRIBE QUERY request, closed on its own line, and nothing else", async () => {
      const { connection, sent } = databricks([row("id", "bigint")]);
      await describeExtractColumns(connection, {
         sql: "SELECT 1 AS `id` -- trailing",
         columns: [{ name: "id" }],
      });
      expect(sent).toEqual(["DESCRIBE QUERY SELECT 1 AS `id` -- trailing\n"]);
   });

   it("maps each scalar type to the DuckDB type that holds it exactly", async () => {
      const { connection } = databricks([
         row("a", "tinyint"),
         row("b", "smallint"),
         row("c", "int"),
         row("d", "bigint"),
         row("e", "float"),
         row("f", "double"),
         row("g", "boolean"),
         row("h", "date"),
         row("i", "timestamp"),
         row("j", "timestamp_ntz"),
         row("k", "decimal(12,2)"),
         row("l", "decimal(38,0)"),
         row("m", "decimal"),
         row("n", "string"),
         row("o", "varchar(10)"),
      ]);
      const d = await describeExtractColumns(connection, {
         sql: "SELECT …",
         columns: [],
      });
      expect(d.findings).toEqual([]);
      expect(d.notices).toEqual([]);
      expect(
         Object.fromEntries(d.columns.map((c) => [c.name, c.duckdbType])),
      ).toEqual({
         a: "TINYINT",
         b: "SMALLINT",
         c: "INTEGER",
         d: "BIGINT",
         e: "FLOAT",
         f: "DOUBLE",
         g: "BOOLEAN",
         h: "DATE",
         i: "TIMESTAMP",
         j: "TIMESTAMP",
         k: "DECIMAL(12,2)",
         l: "DECIMAL(38,0)",
         m: "DECIMAL(10,0)",
         n: "VARCHAR",
         o: "VARCHAR",
      });
      expect(d.columns.find((c) => c.name === "n")?.strings).toEqual([
         { path: "n", comparison: { kind: "bytewise" }, acknowledged: false },
      ]);
   });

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

   it('refuses a case-insensitive column until it is declared compare="exact"', async () => {
      const { connection } = databricks([
         row("region", "string collate UTF8_LCASE"),
      ]);
      const d = await describeExtractColumns(
         connection,
         { sql: "SELECT …", columns: [{ name: "region" }] },
         { target },
      );
      expect(d.findings).toMatchObject([
         {
            code: "extract-collation-unacknowledged",
            message:
               "q.region compares under the collation UTF8_LCASE (case-insensitive) on dbx, so 'Acme' = 'ACME' may hold there; the stored copy compares exactly, where 'Acme' != 'ACME'. Declare #(column) compare=\"exact\" on region to accept that",
            fix: [
               {
                  requiresConfirmation: true,
                  edits: [
                     {
                        kind: "set_column_compare",
                        column: "region",
                        value: "exact",
                     },
                  ],
               },
            ],
         },
      ]);
      const declared = await describeExtractColumns(
         connection,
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

   it('refuses char(n), which ignores trailing spaces, with compare="exact" as the one fix', async () => {
      const { connection } = databricks([row("code", "char(4)")]);
      const d = await describeExtractColumns(
         connection,
         { sql: "SELECT …", columns: [{ name: "code" }] },
         { target },
      );
      expect(d.findings).toHaveLength(1);
      expect(d.findings[0]).toMatchObject({
         code: "extract-collation-unacknowledged",
         fix: [{ edits: [{ kind: "set_column_compare", column: "code" }] }],
      });
      expect(d.findings[0].fix[0].edits).toHaveLength(1);
      expect(d.findings[0].message).toContain(
         "is char(4), which ignores trailing spaces when it compares",
      );
   });

   it("refuses each type no DuckDB type holds, with the expression that maps it", async () => {
      const { connection } = databricks([
         row("b", "binary"),
         row("m", "map<string,int>"),
         row("v", "variant"),
         row("g", "geography(4326)"),
         row("i", "interval day to second"),
         row("n", "void"),
      ]);
      const d = await describeExtractColumns(
         connection,
         {
            sql: "SELECT …",
            columns: ["b", "m", "v", "g", "i", "n"].map((name) => ({ name })),
         },
         { target },
      );
      expect(d.columns.every((c) => c.duckdbType === undefined)).toBe(true);
      expect(
         d.findings.map((f) => [
            f.message,
            f.fix[0]?.edits[0] && "expression" in f.fix[0].edits[0]
               ? f.fix[0].edits[0].expression
               : undefined,
         ]),
      ).toEqual([
         [
            "q.b is binary on dbx; no DuckDB type holds it exactly",
            "hex!string(b)",
         ],
         [
            "q.m is map<string,int> on dbx; no DuckDB type holds it exactly",
            "to_json!string(m)",
         ],
         [
            "q.v is variant on dbx; no DuckDB type holds it exactly",
            "to_json!string(v)",
         ],
         [
            "q.g is geography(4326) on dbx; no DuckDB type holds it exactly",
            "st_aswkt!string(g)",
         ],
         [
            "q.i is interval day to second on dbx; no DuckDB type holds it exactly",
            'i::"STRING"',
         ],
         ["q.n is void on dbx; no DuckDB type holds it exactly", 'n::"STRING"'],
      ]);
   });

   it("refuses an unmapped member under an array with no edit, and the advice in its why", async () => {
      const { connection } = databricks([row("blobs", "array<binary>")]);
      const d = await describeExtractColumns(
         connection,
         { sql: "SELECT …", columns: [{ name: "blobs" }] },
         { target },
      );
      expect(d.findings).toMatchObject([
         {
            code: "extract-type-unmapped",
            location: { column: "blobs[]" },
            fix: [],
         },
      ]);
      expect(d.findings[0].why).toContain(
         "no edit can cast a member inside an array: cast it in the origin's SQL (hex!string({}))",
      );
   });

   it("refuses a type it cannot read as unmapped, with a cast to STRING", async () => {
      const { connection } = databricks([row("x", "struct<a:int")]);
      const d = await describeExtractColumns(
         connection,
         { sql: "SELECT …", columns: [{ name: "x" }] },
         { target },
      );
      expect(d.findings).toMatchObject([
         {
            code: "extract-type-unmapped",
            message:
               "q.x is struct<a:int on dbx; no DuckDB type holds it exactly",
         },
      ]);
   });

   it("is an unreachable origin when Databricks refuses the request, a second statement included", async () => {
      const { connection } = databricks(
         new Error(
            "Databricks SQL error: [PARSE_SYNTAX_ERROR] Syntax error at or near ';'",
         ),
      );
      const d = await describeExtractColumns(
         connection,
         { sql: "SELECT 1; DROP TABLE t", columns: [] },
         { target },
      );
      expect(d.findings).toMatchObject([
         {
            code: "extract-origin-unreachable",
            message:
               "dbx could not describe q: Databricks SQL error: [PARSE_SYNTAX_ERROR] Syntax error at or near ';'",
         },
      ]);
   });

   it("cancels the request at the describe's deadline", async () => {
      const { connection, aborted } = databricks([row("id", "bigint")], 200);
      const d = await describeExtractColumns(
         connection,
         { sql: "SELECT 1", columns: [] },
         { target, timeoutMs: 20 },
      );
      expect(d.findings[0]?.code).toBe("extract-origin-unreachable");
      expect(d.findings[0]?.message).toContain("did not answer within");
      expect(aborted()).toBe(true);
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
