// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Trino describe's conformance table (each type as the judge reads
 * `trinoOriginType`), then its type parser and its PREPARE / DESCRIBE
 * OUTPUT / DEALLOCATE session on a recording coordinator.
 */

import type { Connection } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import {
   bytewise,
   typeTable,
} from "../../test_helpers/conformance/dialect_describe";
import { DescribeDeadline } from "./describe_timeout";
import { judgeExtractColumns } from "./extract_types";
import {
   describeTrinoColumns,
   leadingWord,
   type TrinoQuery,
   trinoOriginType,
} from "./trino_describe";
import { parseTrinoType } from "../materialization/domain/trino_type";

const conn = { name: "tr", dialectName: "trino" } as unknown as Connection;

/** What the judge makes of a column `column` of Trino type `type`. */
function judged(type: string, column = "c") {
   return judgeExtractColumns(
      [{ name: column, type: trinoOriginType(parseTrinoType(type)) }],
      { connectionName: "tr", exactCompare: [] },
   );
}

/** A type no DuckDB type holds: refused, with a cast to varchar or none. */
const unmapped = (type: string, fix: string[]) => ({
   native: type,
   refused: {
      message: `{} is ${type} on tr; no DuckDB type holds it exactly`,
      fix,
   },
});

typeTable(
   "Trino types as an extract stores them",
   [
      ["boolean", "BOOLEAN"],
      ["tinyint", "TINYINT"],
      ["smallint", "SMALLINT"],
      ["integer", "INTEGER"],
      ["bigint", "BIGINT"],
      ["real", "FLOAT"],
      ["double", "DOUBLE"],
      ["decimal(38,10)", "DECIMAL(38,10)"],
      ["decimal(5,0)", "DECIMAL(5,0)"],
      // Never unconstrained: Trino fixes every decimal's precision and scale.
      ["decimal(38,2)", "DECIMAL(38,2)"],
      ["date", "DATE"],
      ["uuid", "UUID"],
      ["varchar", "VARCHAR"],
      ["varchar(5)", "VARCHAR"],
      // Compared byte for byte, so it needs no declaration.
      { native: "varchar(10)", stored: "VARCHAR", text: bytewise },
      ["timestamp(3)", "TIMESTAMP"],
      ["timestamp(9)", "TIMESTAMP"],
      ["timestamp(12)", "TIMESTAMP"],
      ["timestamp(6) with time zone", "TIMESTAMP WITH TIME ZONE"],
      ["timestamp(9) with time zone", "TIMESTAMP WITH TIME ZONE"],
      ["time(3)", "TIME"],
      unmapped("time(3) with time zone", ['{}::"VARCHAR"']),
      unmapped("interval day to second", ['{}::"VARCHAR"']),
      unmapped("interval year to month", ['{}::"VARCHAR"']),
      unmapped("ipaddress", ['{}::"VARCHAR"']),
      unmapped("varbinary", []),
      unmapped("json", []),
      unmapped("map(varchar, integer)", []),
      unmapped("row(integer, varchar)", []),
      unmapped("HyperLogLog", []),
      unmapped("geometry", []),
      {
         // char(n) compares padded: the cast to varchar and compare=exact, one fix.
         native: "char(3)",
         refused: {
            code: "extract-collation-unacknowledged",
            says: "is char(3), which pads with spaces",
            fix: ['{}::"VARCHAR"', "compare=exact"],
            confirm: true,
         },
      },
   ],
   async (native, column) => judged(native, column),
   { echoesOrigin: true },
);

describe("Trino types past the table", () => {
   it("keeps arrays and named rows member by member, every member name quoted", () => {
      const d = judged(
         // As DESCRIBE OUTPUT writes it: names as they are, never quoted.
         "array(row(id bigint, Label varchar, at timestamp(3) with time zone, tags array(varchar)))",
      );
      expect(d.findings).toEqual([]);
      expect(d.columns[0].duckdbType).toBe(
         'STRUCT("id" BIGINT, "Label" VARCHAR, "at" TIMESTAMP WITH TIME ZONE, "tags" VARCHAR[])[]',
      );
      expect(d.columns[0].strings.map((s) => s.path)).toEqual([
         "c[].Label",
         "c[].tags[]",
      ]);
   });
});

describe("parseTrinoType", () => {
   it("reads names, arguments, the words of a type's name, rows and arrays", () => {
      expect(parseTrinoType("timestamp(3) with time zone")).toEqual({
         kind: "named",
         name: "timestamp with time zone",
         args: [3],
         text: "timestamp(3) with time zone",
      });
      expect(parseTrinoType("interval day to second")).toMatchObject({
         name: "interval day to second",
      });
      expect(
         parseTrinoType("row(xy integer, z array(decimal(10,2)))"),
      ).toMatchObject({
         kind: "row",
         fields: [
            { name: "xy", type: { name: "integer" } },
            {
               name: "z",
               type: {
                  kind: "array",
                  element: { name: "decimal", args: [10, 2] },
               },
            },
         ],
      });
      expect(
         parseTrinoType("row(integer, timestamp(3) with time zone)"),
      ).toMatchObject({
         kind: "row",
         fields: [
            { type: { name: "integer" } },
            { type: { name: "timestamp with time zone" } },
         ],
      });
      expect(parseTrinoType("map(varchar(3), array(bigint))")).toMatchObject({
         kind: "map",
      });
   });

   it("reads a row field named like a word that continues a type's name", () => {
      expect(
         parseTrinoType(
            "row(t time(3), x time, zone varchar, ts timestamp(6) with time zone)",
         ),
      ).toMatchObject({
         kind: "row",
         fields: [
            { name: "t", type: { name: "time", args: [3] } },
            { name: "x", type: { name: "time", args: [] } },
            { name: "zone", type: { name: "varchar" } },
            { name: "ts", type: { name: "timestamp with time zone" } },
         ],
      });
   });

   it("refuses a row field whose name holds a quote, which DESCRIBE OUTPUT writes as it is", () => {
      // Trino 476 writes ROW("""a""" bigint) as row("a" bigint): the field
      // is named "a", quotes included, and no reading of the text tells it
      // from a field named a.
      expect(() => parseTrinoType('row("a" bigint)')).toThrow();
      expect(() => parseTrinoType('row(id bigint, "x""y" integer)')).toThrow();
   });

   it("throws on text that is not a type", () => {
      for (const bad of [
         "",
         "array(",
         "row(a integer",
         "decimal(x)",
         "int extra)",
      ]) {
         expect(() => parseTrinoType(bad)).toThrow();
      }
   });
});

describe("the Trino describe", () => {
   /** A coordinator that prepares, describes `rows`, and records each statement. */
   const coordinator = (
      rows: unknown[][],
      columns = [
         "Column Name",
         "Catalog",
         "Schema",
         "Table",
         "Type",
         "Type Size",
         "Aliased",
      ],
   ) => {
      const sent: { sql: string; prepared?: string }[] = [];
      const query: TrinoQuery = async (sql, _deadline, prepared) => {
         sent.push({ sql, ...(prepared !== undefined ? { prepared } : {}) });
         if (sql.startsWith("PREPARE ")) {
            const name = sql.split(" ")[1];
            return { columns: [], rows: [], addedPrepare: `${name}=SELECT+1` };
         }
         if (sql.startsWith("DESCRIBE OUTPUT")) return { columns, rows };
         return { columns: [], rows: [] };
      };
      return { sent, query };
   };

   it("prepares the SQL, describes it by the prepared statement Trino answered, and deallocates it", async () => {
      const { sent, query } = coordinator([
         ["id", "tpch", "tiny", "orders", "bigint", 8, false],
         ["total", "", "", "", "decimal(38,2)", 16, true],
      ]);
      const columns = await describeTrinoColumns(
         conn,
         "SELECT 1",
         new Map([["total", { name: "total", code: "sum(totalprice)" }]]),
         new DescribeDeadline(1000),
         query,
      );
      expect(columns).toEqual([
         {
            name: "id",
            type: { kind: "scalar", origin: "bigint", duckdb: "BIGINT" },
         },
         {
            name: "total",
            type: {
               kind: "scalar",
               origin: "decimal(38,2)",
               duckdb: "DECIMAL(38,2)",
            },
            code: "sum(totalprice)",
         },
      ]);
      const name = sent[0].sql.split(" ")[1];
      expect(name).toMatch(/^publisher_extract_[0-9a-f]{32}$/);
      expect(sent).toEqual([
         { sql: `PREPARE ${name} FROM SELECT 1` },
         { sql: `DESCRIBE OUTPUT ${name}`, prepared: `${name}=SELECT+1` },
         { sql: `DEALLOCATE PREPARE ${name}`, prepared: `${name}=SELECT+1` },
      ]);
   });

   it("deallocates even when the describe fails, and fails for a statement with no output", async () => {
      const failing = coordinator([]);
      await expect(
         describeTrinoColumns(
            conn,
            "SELECT * FROM memory.s.empty_row_type",
            new Map(),
            new DescribeDeadline(1000),
            failing.query,
         ),
      ).rejects.toThrow("not one SELECT");
      expect(failing.sent.map((s) => s.sql.split(" ")[0])).toEqual([
         "PREPARE",
         "DESCRIBE",
         "DEALLOCATE",
      ]);
      const thrown: TrinoQuery = async (sql) => {
         if (sql.startsWith("PREPARE ")) {
            return { columns: [], rows: [], addedPrepare: "p=x" };
         }
         if (sql.startsWith("DESCRIBE")) throw new Error("boom");
         throw new Error("deallocate failed too");
      };
      await expect(
         describeTrinoColumns(
            conn,
            "SELECT 1",
            new Map(),
            new DescribeDeadline(1000),
            thrown,
         ),
      ).rejects.toThrow("boom");
   });

   it("fails when Trino prepares nothing, and reads a type it cannot parse as unmapped", async () => {
      await expect(
         describeTrinoColumns(
            conn,
            "SELECT 1",
            new Map(),
            new DescribeDeadline(1000),
            async () => ({ columns: [], rows: [] }),
         ),
      ).rejects.toThrow("did not prepare");
      const { query } = coordinator([["c", "", "", "", "row(", 0, false]]);
      expect(
         await describeTrinoColumns(
            conn,
            "SELECT 1",
            new Map(),
            new DescribeDeadline(1000),
            query,
         ),
      ).toEqual([{ name: "c", type: { kind: "unmapped", origin: "row(" } }]);
   });

   it("refuses a statement that is not a query before Trino prepares it", async () => {
      for (const sql of [
         "CREATE TABLE memory.s.t AS SELECT 1 AS a",
         "INSERT INTO memory.s.t VALUES (1)",
         "EXPLAIN SELECT 1",
         "-- only a comment",
      ]) {
         const { sent, query } = coordinator([]);
         await expect(
            describeTrinoColumns(
               conn,
               sql,
               new Map(),
               new DescribeDeadline(1000),
               query,
            ),
         ).rejects.toThrow("not one SELECT");
         expect(sent).toEqual([]);
      }
      expect(leadingWord(" /* c */ -- x\n ((select 1))")).toBe("SELECT");
      expect(leadingWord("WITH x AS (SELECT 1) SELECT * FROM x")).toBe("WITH");
      expect(leadingWord("/* unterminated")).toBeUndefined();
   });
});
