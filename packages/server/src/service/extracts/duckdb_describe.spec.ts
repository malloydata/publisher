// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A DuckDB origin's describe, on real in-memory DuckDB instances: the type
 * parser, DuckDB-to-DuckDB types kept as `DESCRIBE` spells them, what Malloy
 * cannot declare refused with a cast, a `NOCASE` column's collation kept
 * (from its table's definition, or the instance's `default_collation`), and
 * a column a `COLLATE` could reach read as unknown. MotherDuck is refused.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { type Connection, SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { recordConnectionType } from "../connection_type";
import {
   describeExtractColumns,
   type ExtractDescription,
   extractQueryOf,
} from "./describe_extract";
import {
   columnCollationIn,
   duckdbFileReadIn,
   parseDuckdbType,
} from "./duckdb_describe";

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

   it("requires a comma between struct fields, and bounds an array's size", () => {
      expect(() => parseDuckdbType("STRUCT(a INTEGER b VARCHAR)")).toThrow();
      expect(() => parseDuckdbType("INTEGER[0]")).toThrow();
      expect(() => parseDuckdbType("INTEGER[100001]")).toThrow();
      expect(parseDuckdbType("INTEGER[100000]")).toMatchObject({
         size: 100000,
      });
   });

   function stuckOn(instance: unknown): {
      connection: Connection;
      sharedInterrupted: () => boolean;
   } {
      let shared = false;
      const connection = {
         name: "stuck",
         dialectName: "duckdb",
         ownedInstance: instance,
         runSQL: async () => ({ rows: [{ d: "memory", s: "main", p: "" }] }),
         connection: {
            interrupt: () => {
               shared = true;
            },
         },
      } as unknown as Connection;
      return { connection, sharedInterrupted: () => shared };
   }

   it("interrupts its own connection, never the shared one, when a describe outlasts its budget", async () => {
      let interrupted = false;
      let closed = false;
      let settle: (e: Error) => void = () => undefined;
      const own = {
         run: async () => undefined,
         runAndReadAll: () =>
            new Promise((_, reject) => {
               settle = reject;
            }),
         interrupt: () => {
            interrupted = true;
            settle(new Error("INTERRUPT"));
         },
         closeSync: () => {
            closed = true;
         },
      };
      const { connection, sharedInterrupted } = stuckOn({
         connect: async () => own,
      });
      const d = await describeExtractColumns(
         connection,
         { sql: "SELECT 1 AS a", columns: [] },
         { target: { queryName: "q" }, timeoutMs: 200 },
      );
      expect(d.findings.map((f) => f.code)).toEqual([
         "extract-origin-unreachable",
      ]);
      expect(interrupted).toBe(true);
      expect(sharedInterrupted()).toBe(false);
      await new Promise((r) => setTimeout(r, 0));
      expect(closed).toBe(true);
   });

   it("fails closed when the connection has no native instance to describe on", async () => {
      const { connection, sharedInterrupted } = stuckOn(undefined);
      const d = await describeExtractColumns(
         connection,
         { sql: "SELECT 1 AS a", columns: [] },
         { target: { queryName: "q" }, timeoutMs: 200 },
      );
      expect(d.findings.map((f) => f.code)).toEqual([
         "extract-origin-unreachable",
      ]);
      expect(d.findings[0].message).toContain("no native instance");
      expect(sharedInterrupted()).toBe(false);
   });

   it("finds a column's COLLATE in its table's definition", () => {
      const sql =
         'CREATE TABLE t(id INTEGER, "Name" VARCHAR COLLATE NOCASE, note VARCHAR, d DECIMAL(3,1));';
      expect(columnCollationIn(sql, "Name")).toBe("NOCASE");
      expect(columnCollationIn(sql, "note")).toBeUndefined();
      expect(columnCollationIn(sql, "d")).toBeUndefined();
   });
});

const MODEL = (dir: string) => `
source: t is duckdb.table('main.t')
source: f is duckdb.table('${path.join(dir, "rows.parquet")}')
query: kept is t -> {
  select: id, big, amount, ts, tsn, tags, rec, arr3, name, note
}
query: refused is t -> { select: m, u, e, bl, iv }
query: computed is t -> { select: upper_name is upper(note) }
query: from_file is f -> { select: id, label }
`;

const FILE_MODEL = (dir: string) => `
source: f is duckdb.table('${path.join(dir, "rows.parquet")}')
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

describe("describeExtractColumns on DuckDB", () => {
   let dir: string;
   let duck: DuckDBConnection;

   beforeAll(async () => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "extract-duckdb-"));
      // A file of its own: in-memory instances are shared in a process.
      duck = new DuckDBConnection("duckdb", path.join(dir, "origin.duckdb"));
      await duck.runSQL(`CREATE TYPE mood AS ENUM ('ok', 'sad')`);
      await duck.runSQL(`CREATE TABLE t (
         id INTEGER, big HUGEINT, amount DECIMAL(12,2), ts TIMESTAMPTZ, tsn TIMESTAMP_NS,
         tags VARCHAR[], rec STRUCT(a INTEGER, s VARCHAR), arr3 INTEGER[3],
         name VARCHAR COLLATE NOCASE, note VARCHAR,
         m MAP(VARCHAR, INTEGER), u UNION(i INTEGER, s VARCHAR), e mood, bl BLOB, iv INTERVAL)`);
      await duck.runSQL(
         `COPY (SELECT 1 AS id, 'a' AS label) TO '${path.join(dir, "rows.parquet")}' (FORMAT parquet)`,
      );
   });

   afterAll(async () => {
      await duck.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("keeps every type the copy holds as DuckDB spells it, and refuses a NOCASE column until it is declared exact", async () => {
      const d = await describeOn(duck, MODEL(dir), "kept", ["name"]);
      expect(types(d)).toEqual({
         id: "INTEGER",
         big: "HUGEINT",
         amount: "DECIMAL(12,2)",
         ts: "TIMESTAMP WITH TIME ZONE",
         tsn: "TIMESTAMP_NS",
         tags: "VARCHAR[]",
         rec: "STRUCT(a INTEGER, s VARCHAR)",
         arr3: "INTEGER[3]",
         name: "VARCHAR",
         note: "VARCHAR",
      });
      expect(d.findings).toEqual([]);
      expect(d.notices).toEqual([]);
      expect(d.columns.find((c) => c.name === "name")?.strings).toEqual([
         {
            path: "name",
            comparison: {
               kind: "equality",
               reason:
                  "compares under the collation NOCASE, which ignores case",
            },
            acknowledged: true,
         },
      ]);
      // Undeclared, the NOCASE column is refused: DuckLake, where the copy
      // lands, cannot hold its collation, so the copy compares it exactly.
      const refused = await describeOn(duck, MODEL(dir), "kept");
      expect(refused.findings.map((f) => [f.code, f.location.column])).toEqual([
         ["extract-collation-unacknowledged", "name"],
      ]);
      expect(refused.findings[0].message).toBe(
         `kept.name compares under the collation NOCASE, which ignores case on duckdb, so 'Acme' = 'ACME' may hold there; the stored copy compares exactly, where 'Acme' != 'ACME'. Declare #(column) compare="exact" on name to accept that`,
      );
   });

   it("refuses MAP, UNION, ENUM, BLOB and INTERVAL, each with a cast to VARCHAR", async () => {
      const d = await describeOn(duck, MODEL(dir), "refused");
      expect(d.findings.map((f) => [f.code, f.location.column])).toEqual([
         ["extract-type-unmapped", "m"],
         ["extract-type-unmapped", "u"],
         ["extract-type-unmapped", "e"],
         ["extract-type-unmapped", "bl"],
         ["extract-type-unmapped", "iv"],
      ]);
      expect(d.findings[0].fix[0].edits[0]).toEqual({
         kind: "set_query_column",
         queryName: "refused",
         column: "m",
         expression: 'm::"VARCHAR"',
      });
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

   it("describes on its own connection in the shared one's schema and search path", async () => {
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
