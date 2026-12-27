// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A DuckDB origin's describe, on real DuckDB instances: its conformance
 * table (DuckDB-to-DuckDB types kept as `DESCRIBE` spells them, what Malloy
 * cannot declare refused with a cast), then the type parser, a `NOCASE`
 * column's collation kept (from its table's definition, or the instance's
 * `default_collation`), and a column a `COLLATE` could reach read as
 * unknown. MotherDuck is refused.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { type Connection, SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   refused,
   typeTable,
} from "../../test_helpers/conformance/dialect_describe";
import { recordConnectionType } from "../connections/connection_type";
import {
   describeExtractColumns,
   type ExtractDescription,
} from "./describe_extract";
import { extractQueryOf } from "../../test_helpers/extract_query";
import { duckdbFileReadIn } from "./duckdb_describe";
import { parseDuckdbType } from "../materialization/domain/duckdb_type";

describe("parseDuckdbType", () => {
   it("reads nested, parameterized and multi-word types", () => {
      expect(
         parseDuckdbType(
            'STRUCT(a INTEGER, "b c" VARCHAR[], d DECIMAL(12,2))[]',
         ),
      ).toEqual({
         kind: "list",
         text: 'STRUCT(a INTEGER, "b c" VARCHAR[], d DECIMAL(12,2))[]',
         element: {
            kind: "struct",
            text: 'STRUCT(a INTEGER, "b c" VARCHAR[], d DECIMAL(12,2))',
            fields: [
               {
                  name: "a",
                  type: { kind: "named", name: "INTEGER", text: "INTEGER" },
               },
               {
                  name: "b c",
                  type: {
                     kind: "list",
                     text: "VARCHAR[]",
                     element: {
                        kind: "named",
                        name: "VARCHAR",
                        text: "VARCHAR",
                     },
                  },
               },
               {
                  name: "d",
                  type: {
                     kind: "named",
                     name: "DECIMAL",
                     text: "DECIMAL(12,2)",
                  },
               },
            ],
         },
      });
      expect(parseDuckdbType("TIMESTAMP WITH TIME ZONE")).toEqual({
         kind: "named",
         name: "TIMESTAMP WITH TIME ZONE",
         text: "TIMESTAMP WITH TIME ZONE",
      });
      expect(parseDuckdbType("INTEGER[3]")).toMatchObject({
         kind: "list",
         size: 3,
      });
      expect(parseDuckdbType("ENUM('a', 'b,c')")).toEqual({
         kind: "opaque",
         head: "ENUM",
         text: "ENUM('a', 'b,c')",
      });
      expect(parseDuckdbType("MAP(VARCHAR, INTEGER)")).toMatchObject({
         kind: "opaque",
         head: "MAP",
      });
   });

   it("reads DuckDB 2.0's quoted NULL type, alone, in a list and in a struct", () => {
      expect(parseDuckdbType('"NULL"')).toEqual({
         kind: "named",
         name: "NULL",
         text: '"NULL"',
      });
      expect(parseDuckdbType('"NULL"[]')).toEqual({
         kind: "list",
         text: '"NULL"[]',
         element: { kind: "named", name: "NULL", text: '"NULL"' },
      });
      expect(parseDuckdbType('STRUCT(x "NULL")')).toEqual({
         kind: "struct",
         text: 'STRUCT(x "NULL")',
         fields: [
            {
               name: "x",
               type: { kind: "named", name: "NULL", text: '"NULL"' },
            },
         ],
      });
      expect(() => parseDuckdbType('"NULL')).toThrow();
   });

   it("requires a comma between struct fields, and bounds an array's size", () => {
      expect(() => parseDuckdbType("STRUCT(a INTEGER b VARCHAR)")).toThrow();
      expect(() => parseDuckdbType("INTEGER[0]")).toThrow();
      expect(() => parseDuckdbType("INTEGER[100001]")).toThrow();
      expect(parseDuckdbType("INTEGER[100000]")).toMatchObject({
         size: 100000,
      });
   });

   it("waits for a describe past its budget to settle, never interrupting the shared connection", async () => {
      let interrupted = false;
      let settled = false;
      const slow = {
         name: "slow",
         dialectName: "duckdb",
         runSQL: () =>
            new Promise((resolve) =>
               setTimeout(() => {
                  settled = true;
                  resolve({ rows: [] });
               }, 400),
            ),
         connection: {
            interrupt: () => {
               interrupted = true;
            },
         },
      } as unknown as Connection;
      const d = await describeExtractColumns(
         slow,
         { sql: "SELECT 1 AS a", columns: [] },
         { target: { queryName: "q" }, timeoutMs: 100 },
      );
      expect(d.findings.map((f) => f.code)).toEqual([
         "extract-origin-unreachable",
      ]);
      expect(settled).toBe(true);
      expect(interrupted).toBe(false);
   });
});

// With forward slashes, which DuckDB reads on Windows too: a Malloy string
// takes a backslash as an escape, so a Windows path would lose its separators.
const rowsFile = (dir: string) =>
   path.join(dir, "rows.parquet").replaceAll("\\", "/");

const MODEL = (dir: string) => `
source: t is duckdb.table('main.t')
source: f is duckdb.table('${rowsFile(dir)}')
query: kept is t -> { select: name }
query: computed is t -> { select: upper_name is upper(note) }
query: from_file is f -> { select: id, label }
`;

const FILE_MODEL = (dir: string) => `
source: f is duckdb.table('${rowsFile(dir)}')
query: from_file is f -> { select: id, label }
`;

async function describeOn(
   connection: DuckDBConnection,
   model: string,
   query: string,
   exactCompare: string[] = [],
): Promise<ExtractDescription> {
   const runtime = new SingleConnectionRuntime({ connection } as never);
   const prepared = await runtime
      .loadModel(model)
      .loadQueryByName(query)
      .getPreparedQuery();
   return describeExtractColumns(connection, extractQueryOf(prepared), {
      target: { queryName: query },
      exactCompare,
   });
}

const types = (d: ExtractDescription) =>
   Object.fromEntries(d.columns.map((c) => [c.name, c.duckdbType]));

/** One table per row, in a DuckDB file of its own, read through a Malloy query. */
let conformanceDir: string;
let conformanceDuck: DuckDBConnection;
let tables = 0;

beforeAll(async () => {
   conformanceDir = fs.mkdtempSync(path.join(os.tmpdir(), "extract-duckdb-t-"));
   conformanceDuck = new DuckDBConnection(
      "duckdb",
      path.join(conformanceDir, "t.duckdb"),
   );
   await conformanceDuck.runSQL(`CREATE TYPE mood AS ENUM ('ok', 'sad')`);
});

afterAll(async () => {
   await conformanceDuck.close();
   fs.rmSync(conformanceDir, { recursive: true, force: true });
});

/** Malloy cannot declare it: refused, with a cast to VARCHAR. */
const toVarchar = (native: string) =>
   [native, refused('{}::"VARCHAR"')] as const;

typeTable(
   "DuckDB types as an extract stores them",
   [
      ["INTEGER", "INTEGER"],
      // No extract column is a HUGEINT, which DuckLake writes as a double:
      // a BIGINT, range-checked at build.
      ["HUGEINT", "BIGINT"],
      ["DECIMAL(12,2)", "DECIMAL(12,2)"],
      ["TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE"],
      // Timestamps map to microseconds; a value past one fails the build.
      ["TIMESTAMP_NS", "TIMESTAMP"],
      ["VARCHAR[]", "VARCHAR[]"],
      ["STRUCT(a INTEGER, s VARCHAR)", 'STRUCT("a" INTEGER, "s" VARCHAR)'],
      ["VARCHAR", "VARCHAR"],
      {
         // Undeclared, a NOCASE column is refused: DuckLake, where the copy
         // lands, cannot hold its collation, so the copy compares it exactly.
         native: "VARCHAR COLLATE NOCASE",
         refused: {
            code: "extract-collation-unacknowledged",
            message: `q.{} compares under the collation nocase, which ignores case on duckdb, so 'Acme' = 'ACME' may hold there; the stored copy compares exactly, where 'Acme' != 'ACME'. Declare #(column) compare="exact" on {} to accept that`,
         },
      },
      toVarchar("MAP(VARCHAR, INTEGER)"),
      toVarchar("UNION(i INTEGER, s VARCHAR)"),
      toVarchar("mood"),
      toVarchar("BLOB"),
      toVarchar("INTERVAL"),
      toVarchar("INTEGER[3]"),
      toVarchar("BIT"),
      toVarchar("BIGNUM"),
      toVarchar("TIMETZ"),
   ],
   async (native, column) => {
      const table = `t${tables++}`;
      await conformanceDuck.runSQL(
         `CREATE TABLE ${table} (${column} ${native})`,
      );
      return describeOn(
         conformanceDuck,
         `source: s is duckdb.table('main.${table}')\nquery: q is s -> { select: ${column} }`,
         "q",
      );
   },
);

describe("describeExtractColumns on DuckDB", () => {
   let dir: string;
   let duck: DuckDBConnection;

   beforeAll(async () => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "extract-duckdb-"));
      // A file of its own: in-memory instances are shared in a process.
      duck = new DuckDBConnection("duckdb", path.join(dir, "origin.duckdb"));
      await duck.runSQL(
         `CREATE TABLE t (name VARCHAR COLLATE NOCASE, note VARCHAR)`,
      );
      await duck.runSQL(
         `COPY (SELECT 1 AS id, 'a' AS label) TO '${rowsFile(dir)}' (FORMAT parquet)`,
      );
   });

   afterAll(async () => {
      await duck.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("keeps a NOCASE column's collation once it is declared exact", async () => {
      const d = await describeOn(duck, MODEL(dir), "kept", ["name"]);
      expect(types(d)).toEqual({ name: "VARCHAR" });
      expect(d.findings).toEqual([]);
      expect(d.columns[0].strings).toEqual([
         {
            path: "name",
            comparison: {
               kind: "equality",
               reason:
                  "compares under the collation nocase, which ignores case",
            },
            acknowledged: true,
         },
      ]);
   });

   it("stores DuckDB 2.0's NULL type, an untyped NULL, as the INTEGER DuckDB 1.x called it", async () => {
      const d = await describeExtractColumns(
         duck,
         {
            sql: "SELECT NULL AS a, [NULL] AS l, {'x': NULL} AS s",
            columns: [],
         },
         { target: { queryName: "q" } },
      );
      expect(d.findings).toEqual([]);
      expect(types(d)).toEqual({
         a: "INTEGER",
         l: "INTEGER[]",
         s: 'STRUCT("x" INTEGER)',
      });
   });

   it("reports a multi-column describe's findings in column order", async () => {
      await duck.runSQL(`CREATE TABLE refused_t (
         m MAP(VARCHAR, INTEGER), u UNION(i INTEGER, s VARCHAR), bl BLOB,
         iv INTERVAL, arr3 INTEGER[3], bt BIT, bn BIGNUM, tz TIMETZ)`);
      const d = await describeOn(
         duck,
         "source: r is duckdb.table('main.refused_t')\nquery: q is r -> { select: m, u, bl, iv, arr3, bt, bn, tz }",
         "q",
      );
      expect(d.findings.map((f) => [f.code, f.location.column])).toEqual(
         ["m", "u", "bl", "iv", "arr3", "bt", "bn", "tz"].map((c) => [
            "extract-type-unmapped",
            c,
         ]),
      );
   });

   it("reads a computed text column as unknown where a COLLATE could reach it", async () => {
      const d = await describeOn(duck, MODEL(dir), "computed");
      expect(d.findings.map((f) => f.code)).toEqual([
         "extract-collation-unacknowledged",
      ]);
      expect(d.findings[0].message).toContain(
         "could not determine how computed.upper_name compares",
      );
   });

   it("reads a file's text as compared under the instance's default collation", async () => {
      const plain = new DuckDBConnection(
         "duckdb",
         path.join(dir, "plain.duckdb"),
      );
      try {
         const d = await describeOn(plain, FILE_MODEL(dir), "from_file");
         expect(types(d)).toEqual({ id: "INTEGER", label: "VARCHAR" });
         expect(d.columns[1].strings[0].comparison).toEqual({
            kind: "bytewise",
         });
         await plain.runSQL("SET default_collation = 'nocase'");
         const nocase = await describeOn(plain, FILE_MODEL(dir), "from_file");
         expect(nocase.findings.map((f) => f.location.column)).toEqual([
            "label",
         ]);
         expect(nocase.findings[0].message).toContain(
            "compares under the collation nocase, which ignores case",
         );
      } finally {
         await plain.close();
      }
   });

   it("describes in the connection's schema and search path", async () => {
      const scoped = new DuckDBConnection(
         "duckdb",
         path.join(dir, "scoped.duckdb"),
      );
      try {
         await scoped.runSQL(
            "CREATE SCHEMA s2; CREATE TABLE s2.only_here (k BIGINT)",
         );
         await scoped.runSQL("SET search_path = 's2'");
         const d = await describeOn(
            scoped,
            "source: o is duckdb.table('only_here')\nquery: q is o -> { select: k }",
            "q",
         );
         expect(d.findings).toEqual([]);
         expect(types(d)).toEqual({ k: "BIGINT" });
      } finally {
         await scoped.close();
      }
   });

   it("reads a package file by its relative path from the package root, whatever the process's cwd", async () => {
      const pkg = fs.mkdtempSync(path.join(os.tmpdir(), "extract-pkg-"));
      const elsewhere = fs.mkdtempSync(path.join(os.tmpdir(), "extract-cwd-"));
      fs.mkdirSync(path.join(pkg, "data"));
      fs.writeFileSync(path.join(pkg, "data", "x.csv"), "id,label\n1,a\n");
      const cwd = process.cwd();
      const rooted = new DuckDBConnection(
         "duckdb",
         path.join(pkg, "pkg.duckdb"),
         pkg,
      );
      try {
         process.chdir(elsewhere);
         const d = await describeOn(
            rooted,
            "source: x is duckdb.table('data/x.csv')\nquery: q is x -> { select: id, label }",
            "q",
         );
         expect(d.findings).toEqual([]);
         expect(types(d)).toEqual({ id: "BIGINT", label: "VARCHAR" });
      } finally {
         process.chdir(cwd);
         await rooted.close();
         fs.rmSync(pkg, { recursive: true, force: true });
         fs.rmSync(elsewhere, { recursive: true, force: true });
      }
   });

   it("runs nothing but one SELECT, whatever the SQL tries", async () => {
      await duck.runSQL(
         "CREATE OR REPLACE TABLE victim (v INTEGER); INSERT INTO victim VALUES (1)",
      );
      const attempts: [string, string, boolean][] = [
         // [what it is, the SQL, whether it is one harmless SELECT]
         [
            "balanced parentheses",
            "SELECT 1 AS a) t; DROP TABLE victim; SELECT * FROM (SELECT 1 AS a",
            false,
         ],
         ["a second statement", "SELECT 1 AS a; DROP TABLE victim", false],
         [
            "a ; inside a block comment",
            "SELECT 1 AS a /* ; DROP TABLE victim; */",
            true,
         ],
         [
            "the connector's statement separator",
            "SELECT 1 AS a -- hack: split on this\nDROP TABLE victim",
            false,
         ],
         ["dollar quoting", "SELECT $$; DROP TABLE victim;$$ AS a", true],
         ["an E'' string", "SELECT E'\\'; DROP TABLE victim; --' AS a", true],
         ["a DROP", "DROP TABLE victim", false],
         ["an INSERT", "INSERT INTO victim VALUES (2)", false],
      ];
      for (const [what, sql, harmless] of attempts) {
         const d = await describeExtractColumns(
            duck,
            { sql, columns: [] },
            { target: { queryName: "q" } },
         );
         const codes = d.findings.map((f) => f.code);
         if (harmless) {
            expect(codes, what).not.toContain("extract-origin-unreachable");
         } else {
            expect(codes, what).toEqual(["extract-origin-unreachable"]);
            expect(d.findings[0].message, what).toContain("is not one SELECT");
         }
         const left = await duck.runSQL("SELECT v FROM victim ORDER BY v");
         expect(left.rows, what).toEqual([{ v: 1 }]);
      }
   });

   it("evaluates no function of the caller's text: a raising call, a macro, a failing constant cast, a file read", async () => {
      const secret = path.join(dir, "secret.txt");
      fs.writeFileSync(secret, "s3cr3t");
      await duck.runSQL("CREATE OR REPLACE MACRO boom() AS error('macro ran')");
      for (const sql of [
         "SELECT error('ran') AS a",
         "SELECT 1 AS a WHERE error('ran in where') IS NULL",
         "SELECT boom() AS a",
         "SELECT 'abc'::INTEGER AS a",
         "SELECT 1 AS a LIMIT error('ran in limit')::INTEGER",
         `SELECT (SELECT content FROM read_text('${secret}'))::INTEGER AS a`,
      ]) {
         const d = await describeExtractColumns(
            duck,
            { sql, columns: [] },
            { target: { queryName: "q" } },
         );
         expect(d.findings, sql).toEqual([]);
         expect(
            d.columns.map((c) => c.name),
            sql,
         ).toEqual(["a"]);
         expect(JSON.stringify(d), sql).not.toContain("s3cr3t");
      }
   });

   it("names the file a query reads, by DuckDB's parse, for the proxy route to refuse", async () => {
      expect(await duckdbFileReadIn("SELECT * FROM read_csv('/x/y.csv')")).toBe(
         "the table function read_csv",
      );
      expect(await duckdbFileReadIn("SELECT * FROM 'data/x.parquet'")).toBe(
         "data/x.parquet",
      );
      expect(
         await duckdbFileReadIn(
            "SELECT (SELECT content FROM read_text('/etc/hosts')) AS a",
         ),
      ).toBe("the table function read_text");
      expect(
         await duckdbFileReadIn(
            "WITH w AS (SELECT * FROM glob('*')) SELECT * FROM w",
         ),
      ).toBe("the table function glob");
      expect(await duckdbFileReadIn("SELECT id FROM main.t")).toBeUndefined();
   });

   it("refuses MotherDuck, whose organization it cannot tell", async () => {
      const md = recordConnectionType(
         new DuckDBConnection("md", ":memory:"),
         "motherduck",
      );
      try {
         const d = await describeExtractColumns(
            md,
            { sql: "SELECT 1 AS x", columns: [] },
            { target: { queryName: "q" } },
         );
         expect(d.findings).toEqual([
            expect.objectContaining({
               code: "extract-origin-unsupported",
               why: expect.stringContaining(
                  "MotherDuck cannot be an extract origin yet",
               ),
            }),
         ]);
      } finally {
         await md.close();
      }
   });
});

describe("a DuckDB column's collation, read from its table's definition", () => {
   let dir: string;
   let duck: DuckDBConnection;

   beforeAll(async () => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "extract-collate-"));
      duck = new DuckDBConnection("duckdb", path.join(dir, "c.duckdb"));
      await duck.runSQL(
         "CREATE TABLE dflt (name VARCHAR DEFAULT('a, b COLLATE nocase'), note VARCHAR)",
      );
      await duck.runSQL('CREATE TABLE "Mixed" (s VARCHAR COLLATE nocase)');
   });

   afterAll(async () => {
      await duck.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   const comparisons = (d: ExtractDescription) =>
      Object.fromEntries(
         d.columns.map((c) => [c.name, c.strings[0]?.comparison]),
      );

   it("fails closed on a COLLATE inside a DEFAULT, which no column can be given", async () => {
      const d = await describeOn(
         duck,
         "source: t is duckdb.table('main.dflt')\nquery: q is t -> { select: name, note }",
         "q",
      );
      const unplaced = {
         kind: "unknown" as const,
         reason:
            "its table's definition holds a COLLATE that cannot be placed on one column",
      };
      expect(comparisons(d)).toEqual({ name: unplaced, note: unplaced });
   });

   it("finds a table whose name differs in case from the path, as DuckDB does", async () => {
      const d = await describeOn(
         duck,
         "source: t is duckdb.table('main.mixed')\nquery: q is t -> { select: s }",
         "q",
      );
      expect(comparisons(d).s).toEqual({
         kind: "equality",
         reason: "compares under the collation nocase, which ignores case",
      });
   });
});
