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
import { SingleConnectionRuntime } from "@malloydata/malloy";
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
import { columnCollationIn, parseDuckdbType } from "./duckdb_describe";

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
